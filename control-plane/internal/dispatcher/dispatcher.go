package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const revokeTimeout = 5 * time.Second

// Config configures a [Dispatcher]. All core collaborators (DeployEnv,
// Catalog, Ledger, Tokens, Hatchet) are required fail-closed.
type Config struct {
	DeployEnv               string
	Catalog                 *workclass.Catalog
	WorkClassResolver       func(ctx context.Context, tenantID string) (*workclass.Catalog, error)
	Ledger                  StoryLedger
	Tokens                  TokenMinter
	Hatchet                 HatchetTrigger
	Metrics                 MetricsProvider
	Locker                  AdvisoryLocker
	AdvisoryLockKey         int64
	OnAttemptDispatched     func(ctx context.Context, tenantID string, story StoryRecord, outcome DispatchOutcome)
	MultiTenant             bool
	DefaultTenantID         string
	WorkflowName            string
	PollInterval            time.Duration
	MaxConcurrent           int
	TokenTTL                time.Duration
	DefaultAllowedMCP       []string
	DefaultSessionMaxTokens int64
	Logger                  *slog.Logger
	Now                     func() time.Time
}

type tenantSlotKey struct {
	tenantID string
	id       string
}

// Dispatcher evaluates ready stories from StoryLedger against RBAC approval
// attestations and canonical pkg/workclass policies fail-closed, mints scoped
// per-attempt tokens, and triggers Hatchet's engineering Deliverable Adapter.
type Dispatcher struct {
	deployEnv               string
	catalog                 *workclass.Catalog
	workClassResolver       func(ctx context.Context, tenantID string) (*workclass.Catalog, error)
	evaluator               *workclass.PolicyEvaluator
	ledger                  StoryLedger
	tokens                  TokenMinter
	hatchet                 HatchetTrigger
	metrics                 MetricsProvider
	locker                  AdvisoryLocker
	advisoryLockKey         int64
	onAttemptDispatched     func(ctx context.Context, tenantID string, story StoryRecord, outcome DispatchOutcome)
	multiTenant             bool
	defaultTenantID         string
	workflowName            string
	pollInterval            time.Duration
	maxConcurrent           int
	tokenTTL                time.Duration
	defaultAllowedMCP       []string
	defaultSessionMaxTokens int64
	log                     *slog.Logger
	nowFn                   func() time.Time

	tickActive atomic.Bool

	mu         sync.Mutex
	inFlight   map[tenantSlotKey]string // (tenant_id, story_id) -> workclass_id
	inFlightWC map[tenantSlotKey]int    // (tenant_id, workclass_id) -> count
}

// New constructs a validated Dispatcher. Fails closed if any mandatory
// dependency is missing.
func New(cfg Config) (*Dispatcher, error) {
	deployEnv := strings.TrimSpace(cfg.DeployEnv)
	if deployEnv == "" {
		return nil, errors.New("dispatcher: deploy_env is required")
	}
	if cfg.Catalog == nil {
		return nil, errors.New("dispatcher: workclass catalog is required")
	}
	if cfg.Ledger == nil {
		return nil, errors.New("dispatcher: story ledger is required")
	}
	if cfg.Tokens == nil {
		return nil, errors.New("dispatcher: token minter is required")
	}
	if cfg.Hatchet == nil {
		return nil, errors.New("dispatcher: hatchet trigger is required")
	}
	if cfg.MaxConcurrent < 0 {
		return nil, errors.New("dispatcher: max_concurrent must be non-negative")
	}
	if cfg.TokenTTL < 0 {
		return nil, errors.New("dispatcher: token_ttl must be non-negative")
	}
	if cfg.DefaultSessionMaxTokens < 0 {
		return nil, errors.New("dispatcher: default_session_max_tokens must be non-negative")
	}

	wf := strings.TrimSpace(cfg.WorkflowName)
	if wf == "" {
		wf = DefaultWorkflowName
	}
	poll := cfg.PollInterval
	if poll <= 0 {
		poll = DefaultPollInterval
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	lockKey := cfg.AdvisoryLockKey
	if lockKey == 0 {
		lockKey = DefaultAdvisoryLockKey
	}
	defaultTenant := strings.TrimSpace(cfg.DefaultTenantID)
	if defaultTenant == "" {
		defaultTenant = DefaultTenantID
	}

	return &Dispatcher{
		deployEnv:               deployEnv,
		catalog:                 cfg.Catalog,
		workClassResolver:       cfg.WorkClassResolver,
		evaluator:               workclass.NewPolicyEvaluator(cfg.Catalog),
		ledger:                  cfg.Ledger,
		tokens:                  cfg.Tokens,
		hatchet:                 cfg.Hatchet,
		metrics:                 cfg.Metrics,
		locker:                  cfg.Locker,
		advisoryLockKey:         lockKey,
		onAttemptDispatched:     cfg.OnAttemptDispatched,
		multiTenant:             cfg.MultiTenant,
		defaultTenantID:         defaultTenant,
		workflowName:            wf,
		pollInterval:            poll,
		maxConcurrent:           cfg.MaxConcurrent,
		tokenTTL:                cfg.TokenTTL,
		defaultAllowedMCP:       sortedUniqueTrimmed(cfg.DefaultAllowedMCP),
		defaultSessionMaxTokens: cfg.DefaultSessionMaxTokens,
		log:                     log,
		nowFn:                   nowFn,
		inFlight:                make(map[tenantSlotKey]string),
		inFlightWC:              make(map[tenantSlotKey]int),
	}, nil
}

// Run executes an immediate dispatch tick and then polls StoryLedger on
// PollInterval until ctx is canceled, returning nil on clean cancellation.
func (d *Dispatcher) Run(ctx context.Context) error {
	if _, err := d.Tick(ctx); err != nil && ctx.Err() == nil {
		d.log.Warn("story dispatch tick failed", slog.String("error", err.Error()))
	}

	ticker := time.NewTicker(d.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if _, err := d.Tick(ctx); err != nil && ctx.Err() == nil {
				d.log.Warn("story dispatch tick failed", slog.String("error", err.Error()))
			}
		}
	}
}

// ReleaseStory releases the in-flight dedup and concurrency slot for storyID
// once Hatchet reports completion or terminal failure. Prefer
// ReleaseStoryForTenant in multi-tenant deployments.
func (d *Dispatcher) ReleaseStory(storyID string) {
	id := strings.TrimSpace(storyID)
	if id == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	defKey := tenantSlotKey{tenantID: d.defaultTenantID, id: id}
	if wc, ok := d.inFlight[defKey]; ok {
		delete(d.inFlight, defKey)
		d.decrementWCLocked(d.defaultTenantID, wc)
		return
	}
	var matchKey tenantSlotKey
	matches := 0
	for k := range d.inFlight {
		if k.id == id {
			matchKey = k
			matches++
		}
	}
	if matches == 1 {
		wc := d.inFlight[matchKey]
		delete(d.inFlight, matchKey)
		d.decrementWCLocked(matchKey.tenantID, wc)
	}
}

// ReleaseStoryForTenant releases the in-flight dedup and concurrency slot for
// (tenantID, storyID) once Hatchet reports completion or terminal failure.
func (d *Dispatcher) ReleaseStoryForTenant(tenantID, storyID string) {
	id := strings.TrimSpace(storyID)
	if id == "" {
		return
	}
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		tid = d.defaultTenantID
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	k := tenantSlotKey{tenantID: tid, id: id}
	if wc, ok := d.inFlight[k]; ok {
		delete(d.inFlight, k)
		d.decrementWCLocked(tid, wc)
	}
}

func (d *Dispatcher) decrementWCLocked(tenantID, wc string) {
	wcKey := tenantSlotKey{tenantID: tenantID, id: wc}
	if d.inFlightWC[wcKey] > 1 {
		d.inFlightWC[wcKey]--
	} else {
		delete(d.inFlightWC, wcKey)
	}
}

// InFlightCount returns the total number of stories currently tracked as in-flight.
func (d *Dispatcher) InFlightCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.inFlight)
}

// InFlightCountForTenant returns the number of stories currently in-flight for tenantID.
func (d *Dispatcher) InFlightCountForTenant(tenantID string) int {
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		tid = d.defaultTenantID
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for k := range d.inFlight {
		if k.tenantID == tid {
			n++
		}
	}
	return n
}

func isTerminalStoryStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "done", "completed", "delivered", "merged", "failed", "canceled", "cancelled", "rejected", "archived":
		return true
	default:
		return false
	}
}

// reconcileInFlight releases in-flight concurrency slots for stories that have
// transitioned to a terminal ledger status (e.g. done, delivered, merged,
// failed, canceled) or been deleted since dispatch.
func (d *Dispatcher) reconcileInFlight(ctx context.Context) {
	tgetter, hasTenantGetter := d.ledger.(TenantStoryGetter)
	getter, hasGetter := d.ledger.(StoryGetter)
	if !hasTenantGetter && !hasGetter {
		return
	}
	d.mu.Lock()
	if len(d.inFlight) == 0 {
		d.mu.Unlock()
		return
	}
	keys := make([]tenantSlotKey, 0, len(d.inFlight))
	for k := range d.inFlight {
		keys = append(keys, k)
	}
	d.mu.Unlock()

	for _, k := range keys {
		tctx := ContextWithTenantID(ctx, k.tenantID)
		var (
			rec   StoryRecord
			found bool
			err   error
		)
		if hasTenantGetter {
			rec, found, err = tgetter.GetStoryForTenant(tctx, k.tenantID, k.id)
		} else {
			rec, found, err = getter.GetStory(tctx, k.id)
		}
		if err != nil || !found {
			continue
		}
		if isTerminalStoryStatus(rec.Status) {
			d.ReleaseStoryForTenant(k.tenantID, k.id)
		}
	}
}

// Tick runs one single-flight dispatch pass over StoryLedger.ListDispatchable.
// If another tick is already in progress locally or on another HA replica
// holding the advisory lock, Tick returns immediately with Skipped=true rather
// than overlapping ledger scans.
func (d *Dispatcher) Tick(ctx context.Context) (TickResult, error) {
	if !d.tickActive.CompareAndSwap(false, true) {
		return TickResult{Skipped: true}, nil
	}
	defer d.tickActive.Store(false)

	if d.locker != nil {
		release, acquired, err := d.locker.TryAdvisoryLock(ctx, d.advisoryLockKey)
		if err != nil {
			return TickResult{}, fmt.Errorf("dispatcher: acquire advisory lock: %w", err)
		}
		if !acquired {
			return TickResult{Skipped: true}, nil
		}
		defer release()
	}

	d.reconcileInFlight(ctx)

	stories, err := d.ledger.ListDispatchable(ctx)
	if err != nil {
		return TickResult{}, fmt.Errorf("dispatcher: list dispatchable stories: %w", err)
	}

	res := TickResult{
		Outcomes: make([]DispatchOutcome, 0, len(stories)),
	}
	for _, story := range stories {
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		res.Evaluated++
		outcome, derr := d.DispatchStory(ctx, story)
		res.Outcomes = append(res.Outcomes, outcome)
		switch {
		case outcome.Dispatched:
			res.Dispatched++
		case derr != nil || !outcome.Skipped:
			res.Refused++
		}
	}
	return res, nil
}

// DispatchStoryByID loads storyID from StoryLedger (using StoryGetter when
// available, otherwise scanning ListDispatchable) and dispatches it through
// the full fail-closed RBAC and WorkClass gate.
func (d *Dispatcher) DispatchStoryByID(ctx context.Context, storyID string) (DispatchOutcome, error) {
	id := strings.TrimSpace(storyID)
	if !validStoryID(id) {
		return DispatchOutcome{
			StoryID: id,
			Reason:  fmt.Sprintf("invalid story_id %q", id),
		}, fmt.Errorf("%w: invalid story_id %q", ErrInvalidStory, id)
	}

	if getter, ok := d.ledger.(StoryGetter); ok {
		story, found, err := getter.GetStory(ctx, id)
		if err != nil {
			return DispatchOutcome{StoryID: id, Reason: err.Error()}, fmt.Errorf("dispatcher: get story %s: %w", id, err)
		}
		if !found {
			return DispatchOutcome{StoryID: id, Reason: "story not found"}, fmt.Errorf("%w: %s", ErrStoryNotFound, id)
		}
		return d.DispatchStory(ctx, story)
	}

	stories, err := d.ledger.ListDispatchable(ctx)
	if err != nil {
		return DispatchOutcome{StoryID: id, Reason: err.Error()}, fmt.Errorf("dispatcher: list dispatchable stories: %w", err)
	}
	for _, story := range stories {
		if strings.TrimSpace(story.StoryID) == id {
			return d.DispatchStory(ctx, story)
		}
	}
	return DispatchOutcome{StoryID: id, Reason: "story not found in dispatchable ledger"}, fmt.Errorf("%w: %s", ErrStoryNotFound, id)
}

// DispatchStory evaluates a single StoryRecord through RBAC approval,
// pkg/workclass scope/gate/concurrency/budget checks, mints a scoped attempt
// token, triggers Hatchet's engineering workflow, and marks the story
// dispatched in StoryLedger. Any trigger failure revokes the minted token
// fail-closed.
func (d *Dispatcher) DispatchStory(ctx context.Context, story StoryRecord) (DispatchOutcome, error) {
	storyID := strings.TrimSpace(story.StoryID)
	outcome := DispatchOutcome{
		StoryID:      storyID,
		WorkstreamID: strings.TrimSpace(story.WorkstreamID),
		WorkClassID:  strings.TrimSpace(story.WorkClassID),
	}

	if !validStoryID(storyID) {
		err := fmt.Errorf("%w: invalid story_id %q", ErrInvalidStory, story.StoryID)
		outcome.Reason = err.Error()
		return outcome, err
	}
	if outcome.WorkstreamID == "" {
		outcome.WorkstreamID = storyID
	}

	tenantID, err := d.resolveTenantID(ctx, story)
	if err != nil {
		outcome.Reason = err.Error()
		return outcome, err
	}
	story.TenantID = tenantID
	outcome.TenantID = tenantID
	ctx = ContextWithTenantID(ctx, tenantID)

	// Refuse stories whose status or dependency flag indicates they are not dispatchable.
	if err := validateStoryLifecycleState(story); err != nil {
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}

	// Validate repository, branches, merge strategy, and optional multi-repo declarations.
	normalizedRepo, branch, baseBranch, mergeStrategy, err := validateStoryFields(story)
	if err != nil {
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}

	// Resolve tenant-scoped WorkClass catalog (falling back to base catalog).
	cat, eval, err := d.catalogForTenant(ctx, tenantID)
	if err != nil {
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}

	// Resolve canonical WorkClass from pkg/workclass catalog fail-closed.
	wc, err := d.resolveWorkClassInCatalog(cat, eval, story, normalizedRepo)
	if err != nil {
		outcome.DenialReason = denialReasonFromErr(err)
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}
	outcome.WorkClassID = wc.ID

	// Enforce RBAC ApprovalAttestation and pkg/workclass pre_execute gate fail-closed.
	att, humanApproved, err := d.authorizePreExecute(story, wc)
	if err != nil {
		outcome.DenialReason = denialReasonFromErr(err)
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}

	// Build and validate scheduling StepRequirements + Hatchet DesiredWorkerLabels.
	reqs, err := d.buildStepRequirements(story, outcome.WorkstreamID)
	if err != nil {
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}

	// Query live WorkClass metrics fail-closed before reserving a concurrency slot.
	var metrics WorkClassMetrics
	if d.metrics != nil {
		metrics, err = d.metrics.WorkClassMetrics(ctx, wc.ID, normalizedRepo)
		if err != nil {
			err = fmt.Errorf("%w: workclass %q metrics unavailable: %w", ErrPolicyDenied, wc.ID, err)
			outcome.Reason = err.Error()
			d.recordFailure(ctx, storyID, outcome.Reason)
			return outcome, err
		}
	}

	attempt := story.Attempt
	if attempt <= 0 {
		attempt = 1
	}
	retries := story.Retries
	if retries < 0 {
		err := fmt.Errorf("%w: retries must be non-negative (got %d)", ErrInvalidStory, retries)
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}
	if story.SpawnDepth < 0 {
		err := fmt.Errorf("%w: spawn_depth must be non-negative (got %d)", ErrInvalidStory, story.SpawnDepth)
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}
	spentUSD := max(story.SpentUSD, metrics.SpentUSD)

	// Reconcile terminal in-flight stories so completed/canceled/delivered workstreams
	// free concurrency slots before checking caps.
	d.reconcileInFlight(ctx)

	// Atomically check per-(tenant, story) dedup, global cap, and WorkClass CheckSpawn,
	// then reserve the in-flight slot so concurrent ticks/calls cannot race past caps.
	if dec, rerr := d.reserveSlot(eval, tenantID, storyID, wc, normalizedRepo, metrics, story.SpawnDepth, retries, spentUSD, story.EstimatedUSD); rerr != nil {
		outcome.DenialReason = dec.Reason
		outcome.Reason = rerr.Error()
		if errors.Is(rerr, ErrAlreadyInFlight) {
			outcome.Skipped = true
		} else {
			d.recordFailure(ctx, storyID, outcome.Reason)
		}
		return outcome, rerr
	}

	// Any failure before Hatchet accepts releases the reserved slot.
	dispatched := false
	defer func() {
		if !dispatched {
			d.ReleaseStoryForTenant(tenantID, storyID)
		}
	}()

	// Mint scoped per-attempt token with workclass budget ceilings and forge grants.
	mintReq, err := d.buildMintRequest(story, outcome.WorkstreamID, wc, normalizedRepo, attempt, spentUSD, att)
	if err != nil {
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}
	minted, err := d.tokens.Mint(ctx, mintReq)
	if err != nil {
		err = fmt.Errorf("dispatcher: mint attempt token for %s: %w", storyID, err)
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}

	// Build exact engineering.StorySpec wire payload and Hatchet TriggerRequest.
	resolvedWC := wc.Clone()
	spec := StorySpec{
		TenantID:           tenantID,
		StoryID:            storyID,
		Repository:         normalizedRepo,
		BaseBranch:         baseBranch,
		Branch:             branch,
		Title:              strings.TrimSpace(story.Title),
		AcceptanceCriteria: story.AcceptanceCriteria,
		ReviewMode:         strings.TrimSpace(story.ReviewMode),
		RequireCI:          story.RequireCI || wc.VerificationBar.RequireCI,
		AutoMerge:          story.AutoMerge && wc.Gates.Ship.IsAutoMerge(),
		MergeStrategy:      mergeStrategy,
		ResumeSnapshotRef:  strings.TrimSpace(story.ResumeSnapshotRef),
		ResumeFromWorkerID: strings.TrimSpace(story.ResumeFromWorkerID),
		RemoteDir:          strings.TrimSpace(story.RemoteDir),
		WorkClass:          &resolvedWC,
		WorkClassID:        wc.ID,
		Approval:           att.Clone(),
		HumanApproved:      humanApproved,
		Repositories:       cloneRunRepositories(story.Repositories),
	}

	meta := buildTriggerMetadata(story, outcome.WorkstreamID, wc.ID, normalizedRepo, d.deployEnv, attempt, att)
	triggerReq := TriggerRequest{
		TenantID:            tenantID,
		WorkflowName:        d.workflowName,
		WorkstreamID:        outcome.WorkstreamID,
		StoryID:             storyID,
		WorkClassID:         wc.ID,
		Attempt:             attempt,
		AttemptToken:        minted.Token,
		TokenExpiresAt:      minted.ExpiresAt,
		Spec:                spec,
		Requirements:        reqs,
		DesiredWorkerLabels: reqs.DesiredWorkerLabels(),
		Metadata:            meta,
	}

	receipt, err := d.hatchet.TriggerEngineering(ctx, triggerReq)
	if err != nil {
		// Fail closed: immediately revoke the freshly minted attempt token so
		// zero orphan credentials leak when Hatchet rejects or fails to trigger.
		d.revokeOrphanToken(ctx, storyID, attempt, minted.Token)
		if !errors.Is(err, ErrTriggerFailed) {
			err = fmt.Errorf("%w: %w", ErrTriggerFailed, err)
		}
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}
	if !receipt.Accepted || strings.TrimSpace(receipt.WorkflowRunID) == "" {
		d.revokeOrphanToken(ctx, storyID, attempt, minted.Token)
		err = fmt.Errorf("%w: hatchet did not accept workflow run for %s", ErrTriggerFailed, storyID)
		outcome.Reason = err.Error()
		d.recordFailure(ctx, storyID, outcome.Reason)
		return outcome, err
	}

	// Hatchet accepted the workflow run; keep in-flight slot occupied to prevent
	// duplicate triggers even if ledger confirmation fails.
	dispatched = true

	if err := d.ledger.MarkDispatched(ctx, storyID, receipt.WorkflowRunID, attempt); err != nil {
		outcome.Dispatched = true
		outcome.WorkflowRunID = receipt.WorkflowRunID
		outcome.Attempt = attempt
		outcome.Reason = fmt.Sprintf("hatchet run %s triggered but ledger MarkDispatched failed: %v", receipt.WorkflowRunID, err)
		d.log.Error("story triggered in hatchet but ledger update failed",
			slog.String("tenant_id", tenantID),
			slog.String("story_id", storyID),
			slog.String("workflow_run_id", receipt.WorkflowRunID),
			slog.Int("attempt", attempt),
			slog.String("error", err.Error()),
		)
		return outcome, fmt.Errorf("dispatcher: mark dispatched %s: %w", storyID, err)
	}

	d.log.Info("story dispatched to hatchet engineering workflow",
		slog.String("tenant_id", tenantID),
		slog.String("story_id", storyID),
		slog.String("workstream_id", outcome.WorkstreamID),
		slog.String("work_class", wc.ID),
		slog.String("repository", normalizedRepo),
		slog.String("workflow_run_id", receipt.WorkflowRunID),
		slog.Int("attempt", attempt),
	)

	outcome.Dispatched = true
	outcome.WorkflowRunID = receipt.WorkflowRunID
	outcome.Attempt = attempt
	if d.onAttemptDispatched != nil {
		d.onAttemptDispatched(ctx, tenantID, story, outcome)
	}
	return outcome, nil
}

func validateStoryLifecycleState(story StoryRecord) error {
	if story.DependenciesMet != nil && !*story.DependenciesMet {
		return fmt.Errorf("%w: story %s has unsatisfied dependencies", ErrDependenciesUnmet, story.StoryID)
	}
	status := strings.ToLower(strings.TrimSpace(story.Status))
	switch status {
	case "", "approved", "ready":
		return nil
	default:
		return fmt.Errorf("%w: story %s status %q is not dispatchable", ErrNotAuthorized, story.StoryID, story.Status)
	}
}

func validateStoryFields(story StoryRecord) (repo, branch, baseBranch, mergeStrategy string, err error) {
	owner, name, err := tokens.SplitGitHubRepo(story.Repository)
	if err != nil {
		return "", "", "", "", fmt.Errorf("%w: %w", ErrInvalidStory, err)
	}
	repo = owner + "/" + name

	baseBranch = strings.TrimSpace(story.BaseBranch)
	if baseBranch == "" {
		baseBranch = DefaultBaseBranch
	}
	if !validBranchName(baseBranch) {
		return "", "", "", "", fmt.Errorf("%w: invalid base_branch %q", ErrInvalidStory, baseBranch)
	}

	branch = strings.TrimSpace(story.Branch)
	if branch == "" {
		branch = "story/" + strings.TrimSpace(story.StoryID)
	}
	if !validBranchName(branch) {
		return "", "", "", "", fmt.Errorf("%w: invalid branch %q", ErrInvalidStory, branch)
	}

	mergeStrategy = strings.ToLower(strings.TrimSpace(story.MergeStrategy))
	if mergeStrategy == "" {
		mergeStrategy = DefaultMergeStrat
	}
	switch mergeStrategy {
	case "merge", "squash", "rebase":
	default:
		return "", "", "", "", fmt.Errorf("%w: unknown merge_strategy %q", ErrInvalidStory, story.MergeStrategy)
	}

	for i, r := range story.Repositories {
		if _, _, rerr := tokens.SplitGitHubRepo(r.Repo); rerr != nil {
			return "", "", "", "", fmt.Errorf("%w: repositories[%d]: %w", ErrInvalidStory, i, rerr)
		}
		acc := strings.ToLower(strings.TrimSpace(r.Access))
		if acc != tokens.ForgeAccessRead && acc != tokens.ForgeAccessWrite {
			return "", "", "", "", fmt.Errorf("%w: repositories[%d]: invalid access %q", ErrInvalidStory, i, r.Access)
		}
	}
	return repo, branch, baseBranch, mergeStrategy, nil
}

type policyError struct {
	base   error
	reason workclass.DenialReason
	msg    string
}

func (e *policyError) Error() string { return e.msg }
func (e *policyError) Unwrap() error { return e.base }

func denialReasonFromErr(err error) workclass.DenialReason {
	if pe, ok := errors.AsType[*policyError](err); ok {
		return pe.reason
	}
	return workclass.ReasonNone
}

func (d *Dispatcher) resolveTenantID(ctx context.Context, story StoryRecord) (string, error) {
	if tid := strings.TrimSpace(story.TenantID); tid != "" {
		return tid, nil
	}
	if tid := TenantIDFromContext(ctx); tid != "" {
		return tid, nil
	}
	if d.multiTenant {
		return "", fmt.Errorf("%w: story %s lacks verified tenant_id in multi-tenant mode", ErrPolicyDenied, story.StoryID)
	}
	return d.defaultTenantID, nil
}

func (d *Dispatcher) catalogForTenant(ctx context.Context, tenantID string) (*workclass.Catalog, *workclass.PolicyEvaluator, error) {
	if d.workClassResolver == nil {
		return d.catalog, d.evaluator, nil
	}
	cat, err := d.workClassResolver(ctx, tenantID)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: resolve tenant workclass catalog for %q: %w", ErrPolicyDenied, tenantID, err)
	}
	if cat == nil {
		return d.catalog, d.evaluator, nil
	}
	return cat, workclass.NewPolicyEvaluator(cat), nil
}

func (d *Dispatcher) resolveWorkClassInCatalog(
	cat *workclass.Catalog,
	eval *workclass.PolicyEvaluator,
	story StoryRecord,
	normalizedRepo string,
) (workclass.WorkClass, error) {
	wcID := strings.TrimSpace(story.WorkClassID)
	if wcID == "" {
		return workclass.WorkClass{}, &policyError{
			base:   ErrPolicyDenied,
			reason: workclass.ReasonUnknownWorkClass,
			msg:    fmt.Sprintf("%s: story %s omits required work_class_id", ErrPolicyDenied, story.StoryID),
		}
	}
	wc, ok := cat.Get(wcID)
	if !ok {
		return workclass.WorkClass{}, &policyError{
			base:   ErrPolicyDenied,
			reason: workclass.ReasonUnknownWorkClass,
			msg:    fmt.Sprintf("%s: unknown workclass %q", ErrPolicyDenied, wcID),
		}
	}
	if err := wc.Validate(); err != nil {
		return workclass.WorkClass{}, &policyError{
			base:   ErrPolicyDenied,
			reason: workclass.ReasonInvalidWorkClass,
			msg:    fmt.Sprintf("%s: %v", ErrPolicyDenied, err),
		}
	}
	if wc.DeliverableAdapter != workclass.AdapterEngineering {
		return workclass.WorkClass{}, &policyError{
			base:   ErrPolicyDenied,
			reason: workclass.ReasonInvalidWorkClass,
			msg:    fmt.Sprintf("%s: workclass %q uses adapter %q, want %q", ErrPolicyDenied, wc.ID, wc.DeliverableAdapter, workclass.AdapterEngineering),
		}
	}
	if len(wc.Scope.Repos) > 0 {
		if !workclass.RepoAllowed(normalizedRepo, wc.Scope.Repos) {
			return workclass.WorkClass{}, &policyError{
				base:   ErrPolicyDenied,
				reason: workclass.ReasonRepoOutOfScope,
				msg:    fmt.Sprintf("%s: workclass %q: repository %q is outside scope.repos", ErrPolicyDenied, wc.ID, normalizedRepo),
			}
		}
		for _, r := range story.Repositories {
			if !workclass.RepoAllowed(r.Repo, wc.Scope.Repos) {
				return workclass.WorkClass{}, &policyError{
					base:   ErrPolicyDenied,
					reason: workclass.ReasonRepoOutOfScope,
					msg:    fmt.Sprintf("%s: workclass %q: sibling repository %q is outside scope.repos", ErrPolicyDenied, wc.ID, r.Repo),
				}
			}
		}
	}
	if story.Trigger != "" {
		dec := eval.CheckTrigger(workclass.TriggerRequest{
			WorkClassID: wc.ID,
			Trigger:     story.Trigger,
			Repo:        normalizedRepo,
		})
		if !dec.Allowed {
			return workclass.WorkClass{}, &policyError{
				base:   ErrPolicyDenied,
				reason: dec.Reason,
				msg:    fmt.Sprintf("%s: %s", ErrPolicyDenied, dec.Message),
			}
		}
	}
	return wc, nil
}

func (d *Dispatcher) authorizePreExecute(story StoryRecord, wc workclass.WorkClass) (*ApprovalAttestation, bool, error) {
	var (
		att           *ApprovalAttestation
		rbacApproved  bool
		humanApproved = story.HumanApproved
		archApproved  bool
	)

	if story.Approval != nil {
		att = story.Approval.Clone()
		if att.IsRevoked() {
			return nil, false, &policyError{
				base:   ErrNotAuthorized,
				reason: workclass.ReasonSignedApprovalReq,
				msg:    fmt.Sprintf("%s: story %s approval status is %q", ErrNotAuthorized, story.StoryID, att.Status),
			}
		}
		if err := att.ValidateApproved(story.StoryID); err != nil {
			return nil, false, &policyError{
				base:   err,
				reason: workclass.ReasonSignedApprovalReq,
				msg:    err.Error(),
			}
		}
		rbacApproved = true
		humanApproved = true
		if wc.ID == workclass.PresetArchBoundary {
			archApproved = true
		}
	}

	gateReq := workclass.GateRequest{
		WorkClassID:                wc.ID,
		Phase:                      workclass.GatePhasePreExecute,
		HumanApproved:              humanApproved,
		SignedApproved:             rbacApproved,
		ArchBoundarySignedApproval: archApproved,
	}
	if _, inBase := d.catalog.Get(wc.ID); inBase {
		catDec := d.evaluator.CheckGate(gateReq)
		if !catDec.Allowed {
			return nil, false, &policyError{
				base:   ErrNotAuthorized,
				reason: catDec.Reason,
				msg:    fmt.Sprintf("%s: %s", ErrNotAuthorized, catDec.Message),
			}
		}
	}
	inlineDec := workclass.EvaluateGate(wc, gateReq)
	if !inlineDec.Allowed {
		return nil, false, &policyError{
			base:   ErrNotAuthorized,
			reason: inlineDec.Reason,
			msg:    fmt.Sprintf("%s: %s", ErrNotAuthorized, inlineDec.Message),
		}
	}
	return att, humanApproved, nil
}

func (d *Dispatcher) buildStepRequirements(story StoryRecord, workstreamID string) (StepRequirements, error) {
	var reqs StepRequirements
	if story.Requirements != nil {
		reqs = story.Requirements.Clone()
	}
	if strings.TrimSpace(reqs.DeployEnv) == "" {
		reqs.DeployEnv = d.deployEnv
	} else if strings.TrimSpace(reqs.DeployEnv) != d.deployEnv {
		return StepRequirements{}, fmt.Errorf("%w: story deploy_env %q does not match dispatcher deploy_env %q", ErrInvalidStory, reqs.DeployEnv, d.deployEnv)
	}
	if strings.TrimSpace(reqs.WorkstreamID) == "" {
		reqs.WorkstreamID = workstreamID
	}
	if len(reqs.Repositories) == 0 && len(story.Repositories) > 0 {
		reqs.Repositories = cloneRunRepositories(story.Repositories)
	}
	if err := reqs.Validate(); err != nil {
		return StepRequirements{}, err
	}
	return reqs, nil
}

func (d *Dispatcher) reserveSlot(
	eval *workclass.PolicyEvaluator,
	tenantID string,
	storyID string,
	wc workclass.WorkClass,
	normalizedRepo string,
	metrics WorkClassMetrics,
	spawnDepth, retries int,
	spentUSD, estimatedUSD float64,
) (workclass.Decision, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	storyKey := tenantSlotKey{tenantID: tenantID, id: storyID}
	if _, exists := d.inFlight[storyKey]; exists {
		return workclass.Decision{}, fmt.Errorf("%w: story %s", ErrAlreadyInFlight, storyID)
	}

	totalInFlight := len(d.inFlight)
	if d.maxConcurrent > 0 && totalInFlight >= d.maxConcurrent {
		dec := workclass.Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      workclass.ReasonConcurrencyExceeded,
			Message:     fmt.Sprintf("global concurrency limit %d reached (%d active)", d.maxConcurrent, totalInFlight),
		}
		return dec, fmt.Errorf("%w: %w: %s", ErrPolicyDenied, ErrConcurrencyLimited, dec.Message)
	}

	wcKey := tenantSlotKey{tenantID: tenantID, id: wc.ID}
	activeRuns := metrics.ActiveRuns + d.inFlightWC[wcKey]
	openPRs := metrics.OpenPRs + d.inFlightWC[wcKey]
	spawnDec := eval.CheckSpawn(workclass.SpawnRequest{
		WorkClassID:  wc.ID,
		ActiveRuns:   activeRuns,
		OpenPRs:      openPRs,
		SpawnDepth:   spawnDepth,
		Retries:      retries,
		SpentUSD:     spentUSD,
		EstimatedUSD: estimatedUSD,
		Repo:         normalizedRepo,
	})
	if !spawnDec.Allowed {
		if spawnDec.Reason == workclass.ReasonConcurrencyExceeded || spawnDec.Reason == workclass.ReasonOpenPRsExceeded {
			return spawnDec, fmt.Errorf("%w: %w: %s", ErrPolicyDenied, ErrConcurrencyLimited, spawnDec.Message)
		}
		return spawnDec, fmt.Errorf("%w: %s", ErrPolicyDenied, spawnDec.Message)
	}

	d.inFlight[storyKey] = wc.ID
	d.inFlightWC[wcKey]++
	return spawnDec, nil
}

func (d *Dispatcher) buildMintRequest(
	story StoryRecord,
	workstreamID string,
	wc workclass.WorkClass,
	normalizedRepo string,
	attempt int,
	spentUSD float64,
	att *ApprovalAttestation,
) (tokens.MintRequest, error) {
	if attempt <= 0 {
		return tokens.MintRequest{}, fmt.Errorf("%w: attempt must be positive", ErrInvalidStory)
	}
	principal := strings.TrimSpace(story.Principal)
	if att != nil && strings.TrimSpace(att.ApprovedBy) != "" {
		principal = strings.TrimSpace(att.ApprovedBy)
	}

	allowedMCP := sortedUniqueTrimmed(story.AllowedMCP)
	if len(allowedMCP) == 0 {
		allowedMCP = slices.Clone(d.defaultAllowedMCP)
	}

	maxUSD := wc.Budget.MaxUSD
	if spentUSD > 0 && maxUSD > 0 {
		remaining := maxUSD - spentUSD
		if remaining <= 0 || math.IsNaN(remaining) || math.IsInf(remaining, 0) {
			return tokens.MintRequest{}, fmt.Errorf("%w: workclass %q has no remaining USD budget", ErrPolicyDenied, wc.ID)
		}
		maxUSD = remaining
	}

	maxTokens := story.SessionMaxTokens
	if maxTokens == 0 {
		maxTokens = d.defaultSessionMaxTokens
	}
	if maxTokens < 0 {
		return tokens.MintRequest{}, fmt.Errorf("%w: session_max_tokens must be non-negative", ErrInvalidStory)
	}

	ttl := wc.Budget.MaxWallClock.Duration()
	if d.tokenTTL > 0 && (ttl <= 0 || d.tokenTTL < ttl) {
		ttl = d.tokenTTL
	}
	var ttlSeconds int64
	if ttl > 0 {
		ttlSeconds = max(1, int64(ttl/time.Second))
	}

	forgeGrant := buildForgeGrant(normalizedRepo, story.Repositories)

	return tokens.MintRequest{
		TenantID:         strings.TrimSpace(story.TenantID),
		Job:              strings.TrimSpace(story.StoryID),
		Attempt:          uint64(attempt), // #nosec G115 -- attempt validated > 0 above
		Flow:             DefaultTokenFlow,
		WorkstreamID:     workstreamID,
		WorkClass:        wc.ID,
		SpawnDepth:       story.SpawnDepth,
		AllowedMCP:       allowedMCP,
		Principal:        principal,
		DelegatedBy:      strings.TrimSpace(story.DelegatedBy),
		SessionMaxUSD:    maxUSD,
		SessionMaxTokens: maxTokens,
		TTLSeconds:       ttlSeconds,
		Forge:            forgeGrant,
	}, nil
}

func buildForgeGrant(primaryRepo string, repos []RunRepository) *tokens.ForgeGrant {
	seen := map[string]int{}
	out := make([]tokens.ForgeRepoGrant, 0, 1+len(repos))

	primaryGrant := tokens.ForgeRepoGrant{
		Repository: primaryRepo,
		Access:     tokens.ForgeAccessWrite,
		Permissions: map[string]string{
			"contents":      "write",
			"pull_requests": "write",
			"checks":        "read",
			"statuses":      "read",
		},
	}
	seen[primaryRepo] = 0
	out = append(out, primaryGrant)

	for _, r := range repos {
		owner, name, err := tokens.SplitGitHubRepo(r.Repo)
		if err != nil {
			continue
		}
		key := owner + "/" + name
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = len(out)
		acc := strings.ToLower(strings.TrimSpace(r.Access))
		if acc == tokens.ForgeAccessWrite {
			out = append(out, tokens.ForgeRepoGrant{
				Repository: key,
				Access:     tokens.ForgeAccessWrite,
				Permissions: map[string]string{
					"contents":      "write",
					"pull_requests": "write",
				},
			})
		} else {
			out = append(out, tokens.ForgeRepoGrant{
				Repository: key,
				Access:     tokens.ForgeAccessRead,
				Permissions: map[string]string{
					"contents": "read",
				},
			})
		}
	}
	return &tokens.ForgeGrant{Repositories: out}
}

func buildTriggerMetadata(
	story StoryRecord,
	workstreamID, workClassID, normalizedRepo, deployEnv string,
	attempt int,
	att *ApprovalAttestation,
) map[string]string {
	meta := map[string]string{
		"story_id":      strings.TrimSpace(story.StoryID),
		"workstream_id": workstreamID,
		"work_class":    workClassID,
		"repository":    normalizedRepo,
		"deploy_env":    deployEnv,
		"attempt":       strconv.Itoa(attempt),
	}
	if tid := strings.TrimSpace(story.TenantID); tid != "" {
		meta["tenant_id"] = tid
	}
	if att != nil {
		if att.AuditID != "" {
			meta["approval_audit_id"] = att.AuditID
		}
		if att.ApprovedBy != "" {
			meta["approved_by"] = att.ApprovedBy
		}
		if att.AuthMethod != "" {
			meta["approval_auth_method"] = att.AuthMethod
		}
	}
	if g := strings.TrimSpace(story.GoalID); g != "" {
		meta["goal_id"] = g
	}
	if c := strings.TrimSpace(story.ChangeID); c != "" {
		meta["change_id"] = c
	}
	for k, v := range story.Labels {
		if k == "" || k == "attempt_token" {
			continue
		}
		if _, reserved := meta[k]; !reserved {
			meta[k] = v
		}
	}
	return meta
}

func (d *Dispatcher) revokeOrphanToken(ctx context.Context, storyID string, attempt int, rawToken string) {
	if rawToken == "" {
		return
	}
	revokeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), revokeTimeout)
	defer cancel()
	if _, err := d.tokens.Revoke(revokeCtx, tokens.RevokeRequest{Token: rawToken}); err != nil {
		d.log.Error("failed to revoke orphan attempt token after hatchet trigger error",
			slog.String("story_id", storyID),
			slog.Int("attempt", attempt),
			slog.String("error", err.Error()),
		)
	}
}

func (d *Dispatcher) recordFailure(ctx context.Context, storyID, reason string) {
	if storyID == "" || d.ledger == nil {
		return
	}
	if err := d.ledger.RecordDispatchFailure(ctx, storyID, reason); err != nil {
		d.log.Warn("failed to record story dispatch failure",
			slog.String("story_id", storyID),
			slog.String("error", err.Error()),
		)
	}
}

func cloneRunRepositories(in []RunRepository) []RunRepository {
	if len(in) == 0 {
		return nil
	}
	out := make([]RunRepository, len(in))
	for i, r := range in {
		out[i] = r.Clone()
	}
	return out
}
