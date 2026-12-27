package releasesteward

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Clock supplies timestamps and cancellable sleeps so soak windows and batch
// windows are deterministic in unit and workflow tests.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }

func (realClock) Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Dependencies holds the external service clients injected into Workflow.
type Dependencies struct {
	FactoryState FactoryStateClient
	Zot          ZotVerifier
	OpenObserve  OpenObserveClient
	FleetSCM     FleetSCMClient
	// CanaryPolicy optionally overrides the default V1HumanGatePolicy
	// extension point for g4-low-risk-canary-prod-autopromote.
	CanaryPolicy CanaryAutoPromoteEvaluator
	// Clock optionally overrides wall clock and sleep for deterministic tests.
	Clock Clock
	// Log receives structured operational diagnostics.
	Log *slog.Logger
}

// Workflow executes the generic release-steward Hatchet workflow stages.
type Workflow struct {
	cfg          Config
	factoryState FactoryStateClient
	zot          ZotVerifier
	openObserve  OpenObserveClient
	fleetSCM     FleetSCMClient
	policy       CanaryAutoPromoteEvaluator
	clock        Clock
	log          *slog.Logger
	rulesByComp  map[string]ArtifactRule
}

// New constructs a validated release-steward Workflow.
func New(cfg Config, deps Dependencies) (*Workflow, error) {
	norm, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	if deps.FactoryState == nil {
		return nil, errors.New("release-steward: factory-state client is required")
	}
	if deps.Zot == nil {
		return nil, errors.New("release-steward: zot verifier is required")
	}
	if deps.OpenObserve == nil {
		return nil, errors.New("release-steward: openobserve-ro client is required")
	}
	if deps.FleetSCM == nil {
		return nil, errors.New("release-steward: fleet SCM client is required")
	}
	policy := deps.CanaryPolicy
	if policy == nil {
		policy = V1HumanGatePolicy{}
	}
	clk := deps.Clock
	if clk == nil {
		clk = realClock{}
	}
	log := deps.Log
	if log == nil {
		log = slog.Default()
	}
	rulesByComp := make(map[string]ArtifactRule, len(norm.Artifacts))
	for _, r := range norm.Artifacts {
		rulesByComp[r.Component] = r
	}
	return &Workflow{
		cfg:          norm,
		factoryState: deps.FactoryState,
		zot:          deps.Zot,
		openObserve:  deps.OpenObserve,
		fleetSCM:     deps.FleetSCM,
		policy:       policy,
		clock:        clk,
		log: log.With(
			slog.String("component", WorkflowActionNamespace),
			slog.String("deploy_env", norm.DeployEnv),
			slog.String("target_environment", norm.TargetEnvironment),
		),
		rulesByComp: rulesByComp,
	}, nil
}

// Config returns the normalized workflow configuration.
func (w *Workflow) Config() Config { return w.cfg }

// NewFromConfig builds a live release-steward Workflow wired to the HTTP/MCP
// endpoints named in cfg. It fails closed if any required endpoint URL is unset.
func NewFromConfig(cfg Config, httpClient *http.Client, log *slog.Logger) (*Workflow, error) {
	norm, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(norm.FactoryState.URL) == "" {
		return nil, errors.New("release-steward: factory_state.url is required")
	}
	if strings.TrimSpace(norm.OpenObserve.URL) == "" {
		return nil, errors.New("release-steward: openobserve.url is required")
	}
	if strings.TrimSpace(norm.Zot.BaseURL) == "" {
		return nil, errors.New("release-steward: zot.base_url is required")
	}
	if strings.TrimSpace(norm.Fleet.SCM.URL) == "" {
		return nil, errors.New("release-steward: fleet.scm.url is required")
	}
	var canaryPolicy CanaryAutoPromoteEvaluator
	if norm.CanaryAutoPromote.Enabled {
		canaryPolicy, err = NewG4LowRiskCanaryPolicyWithStore(NewMCPCanaryCooldownStore(norm.FactoryState, httpClient))
		if err != nil {
			return nil, err
		}
	}
	return New(norm, Dependencies{
		FactoryState: NewMCPFactoryStateClient(norm.FactoryState, httpClient),
		Zot:          NewHTTPZotClient(norm.Zot, httpClient),
		OpenObserve:  NewMCPOpenObserveClient(norm.OpenObserve, httpClient),
		FleetSCM:     NewMCPFleetSCMClient(norm.Fleet.SCM, httpClient),
		CanaryPolicy: canaryPolicy,
		Log:          log,
	})
}

// NewFromConfigFile loads a deployment JSON config file from disk and builds a
// live release-steward Workflow.
func NewFromConfigFile(filePath string, httpClient *http.Client, log *slog.Logger) (*Workflow, error) {
	cfg, err := LoadConfigFile(filePath)
	if err != nil {
		return nil, err
	}
	return NewFromConfig(cfg, httpClient, log)
}

// CollectAndVerify ingests an optional pr.merged build into factory-state,
// evaluates the batch window (bypassing it on urgent ops-repair fast-paths),
// and verifies Forgejo/BuildKit signed zot image digests plus required
// dev/ENV=vm checks for every candidate build.
func (w *Workflow) CollectAndVerify(ctx context.Context, in CollectAndVerifyInput) (BatchVerificationOutput, error) {
	deployEnv := in.DeployEnv
	if deployEnv == "" {
		deployEnv = w.cfg.DeployEnv
	}
	if deployEnv != w.cfg.DeployEnv {
		return BatchVerificationOutput{}, fmt.Errorf("%w: deploy_env %q does not match workflow %q", deliverable.ErrNotAuthorized, deployEnv, w.cfg.DeployEnv)
	}
	targetEnv := in.TargetEnvironment
	if targetEnv == "" {
		targetEnv = w.cfg.TargetEnvironment
	}
	if targetEnv != w.cfg.TargetEnvironment {
		return BatchVerificationOutput{}, fmt.Errorf("%w: target_environment %q does not match workflow %q", deliverable.ErrNotAuthorized, targetEnv, w.cfg.TargetEnvironment)
	}

	if in.Build != nil {
		b := *in.Build
		if b.DeployEnv == "" {
			b.DeployEnv = w.cfg.DeployEnv
		} else if b.DeployEnv != w.cfg.DeployEnv {
			return BatchVerificationOutput{}, fmt.Errorf("%w: build deploy_env %q does not match workflow %q", deliverable.ErrNotAuthorized, b.DeployEnv, w.cfg.DeployEnv)
		}
		if b.TargetEnv == "" {
			b.TargetEnv = w.cfg.TargetEnvironment
		} else if b.TargetEnv != w.cfg.TargetEnvironment {
			return BatchVerificationOutput{}, fmt.Errorf("%w: build target_environment %q does not match workflow %q", deliverable.ErrNotAuthorized, b.TargetEnv, w.cfg.TargetEnvironment)
		}
		if b.MergedAt.IsZero() {
			b.MergedAt = w.clock.Now()
		}
		if b.BuildID == "" {
			b.BuildID = fmt.Sprintf("%s#%d@%s", b.Repository, b.PRNumber, shortSHA(b.CommitSHA))
		}
		if err := w.factoryState.RecordMergedBuild(ctx, b); err != nil {
			return BatchVerificationOutput{}, fmt.Errorf("release-steward: record merged build: %w", err)
		}
	}

	pending, err := w.factoryState.ListPendingBuilds(ctx, w.cfg.DeployEnv, w.cfg.TargetEnvironment)
	if err != nil {
		return BatchVerificationOutput{}, fmt.Errorf("release-steward: list pending builds: %w", err)
	}
	if len(pending) == 0 {
		return BatchVerificationOutput{
			Status:            "empty",
			Ready:             false,
			DeployEnv:         w.cfg.DeployEnv,
			TargetEnvironment: w.cfg.TargetEnvironment,
			BatchReason:       "no pending merged builds",
		}, nil
	}

	slices.SortFunc(pending, func(a, b MergedBuild) int {
		if c := a.MergedAt.Compare(b.MergedAt); c != 0 {
			return c
		}
		return strings.Compare(a.BuildID, b.BuildID)
	})

	urgent := in.Urgent
	urgentReason := ""
	if urgent {
		urgentReason = "trigger marked urgent"
	}
	pendingIDs := make([]string, 0, len(pending))
	for _, b := range pending {
		pendingIDs = append(pendingIDs, b.BuildID)
		if ok, reason := w.isUrgentBuild(b); ok {
			urgent = true
			if urgentReason == "" {
				urgentReason = reason
			}
		}
	}

	now := w.clock.Now()
	oldestAge := max(time.Duration(0), now.Sub(pending[0].MergedAt))
	flush := false
	batchReason := ""
	switch {
	case urgent:
		flush = true
		batchReason = "urgent fast-path bypassed batch wait: " + urgentReason
	case in.ForceFlush:
		flush = true
		batchReason = "explicit batch flush requested"
	case len(pending) >= w.cfg.MaxBatchSize:
		flush = true
		batchReason = fmt.Sprintf("batch size reached max (%d)", w.cfg.MaxBatchSize)
	case oldestAge >= w.cfg.BatchWindow:
		flush = true
		batchReason = fmt.Sprintf("batch window elapsed (%s >= %s)", oldestAge.Round(time.Second), w.cfg.BatchWindow)
	}

	if !flush {
		remaining := w.cfg.BatchWindow - oldestAge
		w.log.Info("batch window still open",
			slog.Int("pending_builds", len(pending)),
			slog.Duration("wait_remaining", remaining),
		)
		return BatchVerificationOutput{
			Status:            "waiting_batch_window",
			Ready:             false,
			DeployEnv:         w.cfg.DeployEnv,
			TargetEnvironment: w.cfg.TargetEnvironment,
			BatchReason:       "batch window still open",
			WaitRemaining:     remaining,
			PendingBuildIDs:   pendingIDs,
		}, nil
	}

	var (
		included      []MergedBuild
		refused       []RefusedBuild
		verifications []DigestVerification
		checksByBuild = make(map[string][]CheckResult, len(pending))
		pinsByComp    = make(map[string]DigestPin)
	)

	for _, build := range pending {
		pins, vers, chks, refusal, verr := w.verifyBuild(ctx, build)
		if verr != nil {
			return BatchVerificationOutput{}, verr
		}
		if refusal != nil {
			if merr := w.factoryState.MarkBuildRefused(ctx, build.BuildID, refusal.Code, refusal.Reason); merr != nil {
				return BatchVerificationOutput{}, fmt.Errorf("release-steward: record refused build %s: %w", build.BuildID, merr)
			}
			refused = append(refused, *refusal)
			w.log.Warn("refused build from promotion batch",
				slog.String("build_id", build.BuildID),
				slog.String("refusal_code", string(refusal.Code)),
				slog.String("reason", refusal.Reason),
			)
			continue
		}
		included = append(included, build)
		checksByBuild[build.BuildID] = chks
		verifications = append(verifications, vers...)
		for _, p := range pins {
			pinsByComp[p.Component] = p
		}
	}

	verifiedPins := sortedPinsFromMap(pinsByComp)
	out := BatchVerificationOutput{
		DeployEnv:           w.cfg.DeployEnv,
		TargetEnvironment:   w.cfg.TargetEnvironment,
		UrgentFastPath:      urgent,
		BatchWaitBypassed:   urgent && oldestAge < w.cfg.BatchWindow,
		BatchReason:         batchReason,
		PendingBuildIDs:     pendingIDs,
		IncludedBuilds:      included,
		RefusedBuilds:       refused,
		VerifiedPins:        verifiedPins,
		DigestVerifications: verifications,
		CheckResults:        checksByBuild,
	}

	if w.cfg.StrictBatch && len(refused) > 0 {
		out.Status = "refused"
		out.Ready = false
		return out, fmt.Errorf("%w: strict batch refused because %d build(s) failed verification (%s: %s)",
			ErrVerificationRefused, len(refused), refused[0].Code, refused[0].Reason)
	}
	if len(included) == 0 || len(verifiedPins) == 0 {
		out.Status = "refused"
		out.Ready = false
		if len(refused) > 0 {
			return out, fmt.Errorf("%w: %d build(s) failed verification (%s: %s)",
				ErrVerificationRefused, len(refused), refused[0].Code, refused[0].Reason)
		}
		return out, fmt.Errorf("%w: no verified image artifacts in pending builds", ErrVerificationRefused)
	}

	out.Status = "ready"
	out.Ready = true
	w.log.Info("verified promotion batch",
		slog.Int("included_builds", len(included)),
		slog.Int("refused_builds", len(refused)),
		slog.Int("pinned_components", len(verifiedPins)),
		slog.Bool("urgent_fast_path", urgent),
	)
	return out, nil
}

// StagePromotion reads current fleet pins (for exact rollback digests), opens
// or updates a single batched fleet promotion PR with a Markdown proof bundle,
// records the awaiting-approval promotion in factory-state, and never
// auto-merges prod fleet manifests in v1.
func (w *Workflow) StagePromotion(ctx context.Context, batch BatchVerificationOutput) (StagePromotionOutput, error) {
	if batch.DeployEnv != "" && batch.DeployEnv != w.cfg.DeployEnv {
		return StagePromotionOutput{}, fmt.Errorf("%w: deploy_env %q does not match workflow %q", deliverable.ErrNotAuthorized, batch.DeployEnv, w.cfg.DeployEnv)
	}
	if batch.TargetEnvironment != "" && batch.TargetEnvironment != w.cfg.TargetEnvironment {
		return StagePromotionOutput{}, fmt.Errorf("%w: target_environment %q does not match workflow %q", deliverable.ErrNotAuthorized, batch.TargetEnvironment, w.cfg.TargetEnvironment)
	}
	if !batch.Ready || len(batch.VerifiedPins) == 0 {
		return StagePromotionOutput{
			Skipped:           true,
			SkipReason:        batch.BatchReason,
			DeployEnv:         w.cfg.DeployEnv,
			TargetEnvironment: w.cfg.TargetEnvironment,
		}, nil
	}

	now := w.clock.Now()
	active, err := w.factoryState.GetActivePromotion(ctx, w.cfg.DeployEnv, w.cfg.TargetEnvironment)
	if err != nil {
		return StagePromotionOutput{}, fmt.Errorf("release-steward: get active promotion: %w", err)
	}

	updating := active != nil &&
		(active.Status == PromotionStatusStaging || active.Status == PromotionStatusAwaitingApproval) &&
		active.PR.Number > 0 && !active.PR.Merged
	if updating {
		livePR, perr := w.fleetSCM.GetPullRequest(ctx, w.cfg.Fleet.Repository, active.PR.Number)
		if perr != nil {
			return StagePromotionOutput{}, fmt.Errorf("release-steward: inspect active promotion PR #%d: %w", active.PR.Number, perr)
		}
		if livePR.Merged || strings.EqualFold(livePR.State, "closed") {
			updating = false
		}
	}

	promotionID := fmt.Sprintf("promo-%s-%s", sanitizeBranchToken(w.cfg.TargetEnvironment), now.UTC().Format("20060102T150405Z"))
	branch := w.cfg.Fleet.PromotionBranchPrefix + promotionID
	existingPR := 0
	createdAt := now
	urgent := batch.UrgentFastPath

	mergedBuilds := make(map[string]MergedBuild, len(batch.IncludedBuilds))
	pinsByComp := make(map[string]DigestPin, len(batch.VerifiedPins))
	rollbackByComp := make(map[string]DigestPin, len(batch.VerifiedPins))
	checksByBuild := make(map[string][]CheckResult, len(batch.CheckResults))
	verifications := slices.Clone(batch.DigestVerifications)
	refused := slices.Clone(batch.RefusedBuilds)

	if updating {
		promotionID = active.PromotionID
		if active.PR.Branch != "" {
			branch = active.PR.Branch
		}
		existingPR = active.PR.Number
		if !active.CreatedAt.IsZero() {
			createdAt = active.CreatedAt
		}
		urgent = urgent || active.Urgent
		for _, b := range active.IncludedBuilds {
			mergedBuilds[b.BuildID] = b
		}
		for _, p := range active.Pins {
			pinsByComp[p.Component] = p
		}
		for _, rp := range active.RollbackPins {
			rollbackByComp[rp.Component] = rp
		}
		for k, v := range active.CheckResults {
			checksByBuild[k] = slices.Clone(v)
		}
		verifications = append(slices.Clone(active.DigestVerifications), verifications...)
		refused = append(slices.Clone(active.RefusedBuilds), refused...)
	}

	for _, b := range batch.IncludedBuilds {
		mergedBuilds[b.BuildID] = b
	}
	for k, v := range batch.CheckResults {
		checksByBuild[k] = slices.Clone(v)
	}
	for _, p := range batch.VerifiedPins {
		if prev, ok := rollbackByComp[p.Component]; ok {
			p.PreviousDigest = prev.Digest
		}
		pinsByComp[p.Component] = p
	}

	// Query fleet repo base branch for exact prior pinned digests of any
	// component whose rollback pin is not already captured.
	var missingComps []string
	for comp := range pinsByComp {
		if _, ok := rollbackByComp[comp]; !ok {
			missingComps = append(missingComps, comp)
		}
	}
	slices.Sort(missingComps)
	if len(missingComps) > 0 {
		currentPins, err := w.fleetSCM.GetCurrentPins(ctx, w.cfg.Fleet.Repository, w.cfg.Fleet.BaseBranch, missingComps)
		if err != nil {
			return StagePromotionOutput{}, fmt.Errorf("release-steward: get current fleet pins: %w", err)
		}
		for _, comp := range missingComps {
			if cur, ok := currentPins[comp]; ok && ValidDigest(cur.Digest) {
				pin := pinsByComp[comp]
				if cur.ManifestPath == "" {
					cur.ManifestPath = pin.ManifestPath
				}
				if cur.Image == "" {
					cur.Image = pin.Image
				}
				if cur.Component == "" {
					cur.Component = comp
				}
				rollbackByComp[comp] = cur
				pin.PreviousDigest = cur.Digest
				pinsByComp[comp] = pin
			}
		}
	}

	finalPins := sortedPinsFromMap(pinsByComp)
	rollbackPins := sortedPinsFromMap(rollbackByComp)

	allBuilds := make([]MergedBuild, 0, len(mergedBuilds))
	for _, b := range mergedBuilds {
		allBuilds = append(allBuilds, b)
	}
	slices.SortFunc(allBuilds, func(a, b MergedBuild) int {
		if c := a.MergedAt.Compare(b.MergedAt); c != 0 {
			return c
		}
		return strings.Compare(a.BuildID, b.BuildID)
	})

	decision, err := w.evaluatePolicy(ctx, promotionID, finalPins, checksByBuild, urgent)
	if err != nil {
		return StagePromotionOutput{}, fmt.Errorf("release-steward: evaluate canary auto-promote policy: %w", err)
	}

	rec := PromotionRecord{
		PromotionID:         promotionID,
		DeployEnv:           w.cfg.DeployEnv,
		TargetEnvironment:   w.cfg.TargetEnvironment,
		FleetRepo:           w.cfg.Fleet.Repository,
		Status:              PromotionStatusAwaitingApproval,
		Urgent:              urgent,
		Pins:                finalPins,
		RollbackPins:        rollbackPins,
		IncludedBuilds:      allBuilds,
		RefusedBuilds:       refused,
		DigestVerifications: verifications,
		CheckResults:        checksByBuild,
		PolicyDecision:      decision,
		CreatedAt:           createdAt,
		UpdatedAt:           now,
	}
	rec.ProofBundle = RenderPromotionProofBundle(rec, now)

	title := formatPromotionTitle(w.cfg.TargetEnvironment, len(allBuilds), len(finalPins), urgent)
	labels := slices.Clone(w.cfg.Fleet.PromotionLabels)
	if urgent && !slices.Contains(labels, "urgent") {
		labels = append(labels, "urgent")
	}

	// V1 safety invariant: UpsertPromotionPR ONLY opens or updates the fleet PR;
	// it never auto-merges prod fleet manifests.
	pr, err := w.fleetSCM.UpsertPromotionPR(ctx, PromotionPRRequest{
		FleetRepo:   w.cfg.Fleet.Repository,
		BaseBranch:  w.cfg.Fleet.BaseBranch,
		Branch:      branch,
		ExistingPR:  existingPR,
		Title:       title,
		Body:        rec.ProofBundle,
		Labels:      labels,
		Pins:        finalPins,
		Urgent:      urgent,
		ProofBundle: rec.ProofBundle,
	})
	if err != nil {
		return StagePromotionOutput{}, fmt.Errorf("release-steward: upsert fleet promotion PR: %w", err)
	}
	if pr.Branch == "" {
		pr.Branch = branch
	}
	rec.PR = pr

	if err := w.factoryState.SavePromotion(ctx, rec); err != nil {
		return StagePromotionOutput{}, fmt.Errorf("release-steward: save promotion record: %w", err)
	}
	includedIDs := make([]string, 0, len(batch.IncludedBuilds))
	for _, b := range batch.IncludedBuilds {
		includedIDs = append(includedIDs, b.BuildID)
	}
	if err := w.factoryState.MarkBuildsPromoted(ctx, includedIDs, rec.PromotionID); err != nil {
		return StagePromotionOutput{}, fmt.Errorf("release-steward: mark builds promoted: %w", err)
	}

	w.log.Info("staged batched fleet promotion PR",
		slog.String("promotion_id", rec.PromotionID),
		slog.Int("pr_number", pr.Number),
		slog.Bool("updated_existing", updating),
		slog.Bool("urgent", urgent),
		slog.Int("pinned_components", len(finalPins)),
	)
	return StagePromotionOutput{
		PromotionID:       rec.PromotionID,
		DeployEnv:         w.cfg.DeployEnv,
		TargetEnvironment: w.cfg.TargetEnvironment,
		UpdatedExistingPR: updating || pr.Updated,
		UrgentFastPath:    urgent,
		PR:                pr,
		Pins:              finalPins,
		RollbackPins:      rollbackPins,
		IncludedBuildIDs:  includedIDs,
		ProofBundle:       rec.ProofBundle,
		PolicyDecision:    decision,
	}, nil
}

// EvaluateHumanGate enforces the human Flux approval gate before any metal prod
// rollout. While the staged promotion PR has not yet been merged by a human,
// it returns NeedsHuman=true so hatchet.Worker parks the durable step without
// retrying or auto-merging.
func (w *Workflow) EvaluateHumanGate(ctx context.Context, in HumanGateInput) (HumanGateOutput, error) {
	if in.DeployEnv != "" && in.DeployEnv != w.cfg.DeployEnv {
		return HumanGateOutput{}, fmt.Errorf("%w: deploy_env %q does not match workflow %q", deliverable.ErrNotAuthorized, in.DeployEnv, w.cfg.DeployEnv)
	}
	if in.Skipped {
		return HumanGateOutput{
			Skipped:       true,
			SkipReason:    in.SkipReason,
			Approved:      false,
			NeedsHuman:    false,
			VerdictReason: in.SkipReason,
		}, nil
	}
	rec, err := w.loadPromotion(ctx, in.PromotionID)
	if err != nil {
		return HumanGateOutput{}, err
	}
	prNumber := in.PRNumber
	if prNumber == 0 {
		prNumber = rec.PR.Number
	}
	if prNumber <= 0 {
		return HumanGateOutput{}, errors.New("release-steward: promotion record has no PR number")
	}

	decision, err := w.evaluatePolicy(ctx, rec.PromotionID, rec.Pins, rec.CheckResults, rec.Urgent)
	if err != nil {
		return HumanGateOutput{}, fmt.Errorf("release-steward: evaluate canary policy: %w", err)
	}

	pr, err := w.fleetSCM.GetPullRequest(ctx, rec.FleetRepo, prNumber)
	if err != nil {
		return HumanGateOutput{}, fmt.Errorf("release-steward: check fleet PR #%d status: %w", prNumber, err)
	}

	if strings.EqualFold(pr.State, "closed") && !pr.Merged {
		rec.PR = pr
		rec.Status = PromotionStatusFailed
		rec.UpdatedAt = w.clock.Now()
		_ = w.factoryState.SavePromotion(ctx, *rec)
		return HumanGateOutput{
			Approved:       false,
			NeedsHuman:     false,
			VerdictReason:  fmt.Sprintf("fleet promotion PR #%d was closed without merging", pr.Number),
			PromotionID:    rec.PromotionID,
			PR:             pr,
			RollbackPins:   rec.RollbackPins,
			PolicyDecision: decision,
		}, fmt.Errorf("%w: fleet promotion PR #%d closed without merge", deliverable.ErrGateFailed, pr.Number)
	}

	if !pr.Merged {
		reason := fmt.Sprintf("paused on human Flux approval gate: waiting for human review and merge of PR #%d (%s)", pr.Number, pr.URL)
		w.log.Info("paused on human Flux approval gate",
			slog.String("promotion_id", rec.PromotionID),
			slog.Int("pr_number", pr.Number),
			slog.String("policy_id", decision.PolicyID),
		)
		return HumanGateOutput{
			Approved:       false,
			NeedsHuman:     true,
			VerdictReason:  reason,
			PromotionID:    rec.PromotionID,
			PR:             pr,
			RollbackPins:   rec.RollbackPins,
			PolicyDecision: decision,
		}, nil
	}

	rec.PR = pr
	rec.Status = PromotionStatusMergedSoaking
	rec.PolicyDecision = decision
	rec.UpdatedAt = w.clock.Now()
	if err := w.factoryState.SavePromotion(ctx, *rec); err != nil {
		return HumanGateOutput{}, fmt.Errorf("release-steward: save merged promotion state: %w", err)
	}

	w.log.Info("human Flux approval gate passed",
		slog.String("promotion_id", rec.PromotionID),
		slog.Int("pr_number", pr.Number),
		slog.String("merged_by", pr.MergedBy),
	)
	return HumanGateOutput{
		Approved:       true,
		NeedsHuman:     false,
		VerdictReason:  fmt.Sprintf("promotion PR #%d merged by %s; starting post-rollout soak watch", pr.Number, defaultDash(pr.MergedBy)),
		PromotionID:    rec.PromotionID,
		PR:             pr,
		RollbackPins:   rec.RollbackPins,
		PolicyDecision: decision,
	}, nil
}

// RunSoakWatch executes the post-rollout OpenObserve soak watch after a human
// merges the promotion PR. It polls configured error-rate, pod-crashloop, and
// active-alert queries over Soak.Duration; if healthy, marks the promotion
// promoted; if a regression trips any threshold, gathers correlated error logs
// and traces, automatically opens a clean rollback PR restoring exact prior
// pinned digests, and emits an urgent operator escalation.
func (w *Workflow) RunSoakWatch(ctx context.Context, in SoakWatchInput) (SoakWatchOutput, error) {
	if in.DeployEnv != "" && in.DeployEnv != w.cfg.DeployEnv {
		return SoakWatchOutput{}, fmt.Errorf("%w: deploy_env %q does not match workflow %q", deliverable.ErrNotAuthorized, in.DeployEnv, w.cfg.DeployEnv)
	}
	if in.Skipped {
		summary := in.SkipReason
		if summary == "" {
			summary = "soak watch skipped because no promotion was staged"
		}
		return SoakWatchOutput{
			Skipped:    true,
			SkipReason: in.SkipReason,
			Healthy:    true,
			Summary:    summary,
		}, nil
	}
	rec, err := w.loadPromotion(ctx, in.PromotionID)
	if err != nil {
		return SoakWatchOutput{}, err
	}
	if rec.Status == PromotionStatusPromoted {
		return SoakWatchOutput{
			PromotionID: rec.PromotionID,
			Status:      PromotionStatusPromoted,
			Healthy:     true,
			Summary:     "promotion already completed healthy soak",
		}, nil
	}
	if rec.Status == PromotionStatusRolledBack && rec.RollbackPR != nil {
		out := SoakWatchOutput{
			PromotionID:        rec.PromotionID,
			Status:             PromotionStatusRolledBack,
			Healthy:            false,
			RegressionDetected: true,
			RollbackPR:         rec.RollbackPR,
			RestoredPins:       rec.RollbackPins,
			EscalationEmitted:  rec.EscalationEmitted,
			Summary:            fmt.Sprintf("rollback PR #%d already opened for promotion %s", rec.RollbackPR.Number, rec.PromotionID),
		}
		if !rec.EscalationEmitted && w.cfg.Soak.EscalateOnRegressionEnabled() {
			if eerr := w.emitRegressionEscalation(ctx, *rec, out, rec.RollbackPR.URL); eerr != nil {
				return out, fmt.Errorf("release-steward: emit urgent escalation: %w", eerr)
			}
			rec.EscalationEmitted = true
			rec.UpdatedAt = w.clock.Now()
			_ = w.factoryState.SavePromotion(ctx, *rec)
			out.EscalationEmitted = true
		}
		return out, nil
	}

	prNumber := in.PRNumber
	if prNumber == 0 {
		prNumber = rec.PR.Number
	}
	if !rec.PR.Merged {
		if prNumber <= 0 {
			return SoakWatchOutput{}, ErrPromotionNotMerged
		}
		pr, gerr := w.fleetSCM.GetPullRequest(ctx, rec.FleetRepo, prNumber)
		if gerr != nil {
			return SoakWatchOutput{}, fmt.Errorf("release-steward: check promotion PR #%d before soak: %w", prNumber, gerr)
		}
		if !pr.Merged {
			return SoakWatchOutput{}, fmt.Errorf("%w: PR #%d state=%q", ErrPromotionNotMerged, pr.Number, pr.State)
		}
		rec.PR = pr
		rec.Status = PromotionStatusMergedSoaking
		rec.UpdatedAt = w.clock.Now()
		if serr := w.factoryState.SavePromotion(ctx, *rec); serr != nil {
			return SoakWatchOutput{}, fmt.Errorf("release-steward: update soaking status: %w", serr)
		}
	}

	soakStart := w.clock.Now()
	soakEnd := soakStart.Add(w.cfg.Soak.Duration)
	consecutive := 0
	polls := 0

	var (
		lastBreaches  []ThresholdBreach
		lastCrashPods []PodStatus
		lastNotReady  []PodStatus
		lastAlerts    []ActiveAlert
		lastTopErrors []LogEntry
		regressed     bool
	)

	for {
		pollNow := w.clock.Now()
		windowStart := pollNow.Add(-w.cfg.Soak.PollInterval)
		if !rec.PR.MergedAt.IsZero() && rec.PR.MergedAt.After(windowStart) && rec.PR.MergedAt.Before(pollNow) {
			windowStart = rec.PR.MergedAt
		}
		if !windowStart.Before(pollNow) {
			windowStart = pollNow.Add(-time.Second)
		}
		window := TimeRange{Start: windowStart, End: pollNow}

		errSample, err := w.openObserve.QueryErrorRate(ctx, w.cfg.Soak.ErrorRateQuery, window)
		if err != nil {
			return SoakWatchOutput{}, fmt.Errorf("release-steward: openobserve error-rate query: %w", err)
		}
		podHealth, err := w.openObserve.QueryPodHealth(ctx, w.cfg.Soak.CrashLoopQuery, window)
		if err != nil {
			return SoakWatchOutput{}, fmt.Errorf("release-steward: openobserve pod-health query: %w", err)
		}
		alerts, err := w.openObserve.QueryActiveAlerts(ctx, w.cfg.Soak.ActiveAlertsQuery, window)
		if err != nil {
			return SoakWatchOutput{}, fmt.Errorf("release-steward: openobserve active-alerts query: %w", err)
		}
		polls++

		breaches, firingAlerts := w.evaluateSoakPoll(errSample, podHealth, alerts)
		if len(breaches) > 0 {
			consecutive++
			lastBreaches = breaches
			lastCrashPods = podHealth.CrashLoopPods
			lastNotReady = podHealth.NotReadyPods
			lastAlerts = firingAlerts
			lastTopErrors = errSample.TopErrors
			w.log.Warn("soak watch detected threshold breach",
				slog.String("promotion_id", rec.PromotionID),
				slog.Int("poll", polls),
				slog.Int("consecutive_breaches", consecutive),
				slog.Int("breach_count", len(breaches)),
			)
			if consecutive >= w.cfg.Soak.ConsecutiveBreaches {
				regressed = true
				break
			}
		} else {
			consecutive = 0
		}

		now := w.clock.Now()
		if !now.Before(soakEnd) {
			break
		}
		sleepFor := min(w.cfg.Soak.PollInterval, soakEnd.Sub(now))
		if err := w.clock.Sleep(ctx, sleepFor); err != nil {
			return SoakWatchOutput{}, err
		}
	}

	finishedAt := w.clock.Now()
	if !regressed {
		rec.Status = PromotionStatusPromoted
		rec.UpdatedAt = finishedAt
		if err := w.factoryState.SavePromotion(ctx, *rec); err != nil {
			return SoakWatchOutput{}, fmt.Errorf("release-steward: mark promotion healthy: %w", err)
		}
		w.log.Info("post-rollout soak completed healthy",
			slog.String("promotion_id", rec.PromotionID),
			slog.Int("polls_completed", polls),
		)
		return SoakWatchOutput{
			PromotionID:        rec.PromotionID,
			Status:             PromotionStatusPromoted,
			Healthy:            true,
			RegressionDetected: false,
			PollsCompleted:     polls,
			SoakStartedAt:      soakStart,
			SoakEndedAt:        finishedAt,
			Summary:            fmt.Sprintf("soak watch completed healthy after %d poll(s) over %s", polls, w.cfg.Soak.Duration),
		}, nil
	}

	// Regression detected: collect correlated error logs & traces from openobserve-ro.
	corrStart := soakStart
	if !corrStart.Before(finishedAt) {
		corrStart = finishedAt.Add(-w.cfg.Soak.PollInterval)
	}
	if !corrStart.Before(finishedAt) {
		corrStart = finishedAt.Add(-time.Second)
	}
	corrWindow := TimeRange{Start: corrStart, End: finishedAt}
	corrLogs, corrTraces, corrErr := w.openObserve.QueryCorrelatedEvidence(
		ctx, w.cfg.Soak.TraceCorrelationQuery, corrWindow, w.cfg.Soak.CorrelatedEvidenceLimit,
	)
	if corrErr != nil {
		w.log.Warn("failed to fetch correlated evidence from openobserve-ro",
			slog.String("promotion_id", rec.PromotionID),
			slog.String("error", corrErr.Error()),
		)
	}
	if len(corrLogs) == 0 && len(lastTopErrors) > 0 {
		corrLogs = slices.Clone(lastTopErrors)
	}

	outStatus := PromotionStatusFailed
	var restoredPins []DigestPin
	if w.cfg.Soak.AutoRollbackEnabled() {
		outStatus = PromotionStatusRolledBack
		restoredPins = slices.Clone(rec.RollbackPins)
	}

	out := SoakWatchOutput{
		PromotionID:        rec.PromotionID,
		Status:             outStatus,
		Healthy:            false,
		RegressionDetected: true,
		PollsCompleted:     polls,
		SoakStartedAt:      soakStart,
		SoakEndedAt:        finishedAt,
		Breaches:           lastBreaches,
		CrashLoopPods:      lastCrashPods,
		NotReadyPods:       lastNotReady,
		ActiveAlerts:       lastAlerts,
		CorrelatedLogs:     corrLogs,
		CorrelatedTraces:   corrTraces,
		RestoredPins:       restoredPins,
	}

	var rollbackPR *PullRequestInfo
	if w.cfg.Soak.AutoRollbackEnabled() {
		if len(rec.RollbackPins) == 0 {
			if w.cfg.Soak.EscalateOnRegressionEnabled() {
				if eerr := w.emitRegressionEscalation(ctx, *rec, out, ""); eerr == nil {
					out.EscalationEmitted = true
				}
			}
			return out, fmt.Errorf("%w: promotion %s regressed but has no rollback pins", ErrNoRollbackPins, rec.PromotionID)
		}
		rollbackBody := RenderRollbackBody(*rec, out)
		rollbackBranch := fmt.Sprintf("%s%s-%s",
			w.cfg.Fleet.RollbackBranchPrefix,
			sanitizeBranchToken(rec.PromotionID),
			finishedAt.UTC().Format("20060102T150405Z"),
		)
		rollbackLabels := slices.Clone(w.cfg.Fleet.RollbackLabels)
		if !slices.Contains(rollbackLabels, "rollback") {
			rollbackLabels = append(rollbackLabels, "rollback")
		}
		if !slices.Contains(rollbackLabels, "urgent") {
			rollbackLabels = append(rollbackLabels, "urgent")
		}
		opened, rerr := w.fleetSCM.OpenRollbackPR(ctx, RollbackPRRequest{
			FleetRepo:         rec.FleetRepo,
			BaseBranch:        w.cfg.Fleet.BaseBranch,
			Branch:            rollbackBranch,
			Title:             fmt.Sprintf("[ROLLBACK] Revert %s promotion PR #%d (%s)", rec.TargetEnvironment, rec.PR.Number, rec.PromotionID),
			Body:              rollbackBody,
			Labels:            rollbackLabels,
			RestorePins:       slices.Clone(rec.RollbackPins),
			FailedPromotionID: rec.PromotionID,
			FailedPRNumber:    rec.PR.Number,
		})
		if rerr != nil {
			if w.cfg.Soak.EscalateOnRegressionEnabled() {
				if eerr := w.emitRegressionEscalation(ctx, *rec, out, ""); eerr == nil {
					out.EscalationEmitted = true
				}
			}
			return out, fmt.Errorf("release-steward: open rollback PR: %w", rerr)
		}
		rollbackPR = &opened
		out.RollbackPR = rollbackPR
		rec.RollbackPR = rollbackPR
	}

	rec.Status = outStatus
	rec.UpdatedAt = finishedAt
	if err := w.factoryState.SavePromotion(ctx, *rec); err != nil {
		return out, fmt.Errorf("release-steward: save rollback state: %w", err)
	}

	rollbackURL := ""
	if rollbackPR != nil {
		rollbackURL = rollbackPR.URL
	}
	if w.cfg.Soak.EscalateOnRegressionEnabled() {
		if err := w.emitRegressionEscalation(ctx, *rec, out, rollbackURL); err != nil {
			return out, fmt.Errorf("release-steward: emit urgent escalation: %w", err)
		}
		out.EscalationEmitted = true
		rec.EscalationEmitted = true
		rec.UpdatedAt = w.clock.Now()
		_ = w.factoryState.SavePromotion(ctx, *rec)
	}

	if rollbackPR != nil {
		out.Summary = fmt.Sprintf("post-rollout regression detected (%d breach(es)); opened rollback PR restoring %d prior digest(s)",
			len(lastBreaches), len(rec.RollbackPins))
	} else {
		out.Summary = fmt.Sprintf("post-rollout regression detected (%d breach(es)); automatic rollback disabled by policy",
			len(lastBreaches))
	}
	w.log.Warn("post-rollout regression triggered automated rollback PR",
		slog.String("promotion_id", rec.PromotionID),
		slog.String("rollback_pr_url", rollbackURL),
		slog.Int("breach_count", len(lastBreaches)),
	)
	return out, nil
}

func (w *Workflow) evaluateSoakPoll(errSample ErrorRateSample, podHealth PodHealthSample, alerts []ActiveAlert) ([]ThresholdBreach, []ActiveAlert) {
	var breaches []ThresholdBreach
	if errSample.ErrorRatePct > w.cfg.Soak.MaxErrorRatePct {
		breaches = append(breaches, ThresholdBreach{
			Metric:    "error_rate",
			Observed:  fmt.Sprintf("%.2f%% (%d/%d)", errSample.ErrorRatePct, errSample.ErrorCount, errSample.TotalCount),
			Threshold: fmt.Sprintf("<= %.2f%%", w.cfg.Soak.MaxErrorRatePct),
			Summary:   fmt.Sprintf("error rate %.2f%% exceeded threshold %.2f%%", errSample.ErrorRatePct, w.cfg.Soak.MaxErrorRatePct),
		})
	}
	if w.cfg.Soak.MaxErrorCount > 0 && errSample.ErrorCount > w.cfg.Soak.MaxErrorCount {
		breaches = append(breaches, ThresholdBreach{
			Metric:    "error_count",
			Observed:  fmt.Sprintf("%d", errSample.ErrorCount),
			Threshold: fmt.Sprintf("<= %d", w.cfg.Soak.MaxErrorCount),
			Summary:   fmt.Sprintf("error count %d exceeded threshold %d", errSample.ErrorCount, w.cfg.Soak.MaxErrorCount),
		})
	}
	if len(podHealth.CrashLoopPods) >= w.cfg.Soak.MaxCrashLoopPods {
		breaches = append(breaches, ThresholdBreach{
			Metric:    "pod_crashloop",
			Observed:  fmt.Sprintf("%d pod(s)", len(podHealth.CrashLoopPods)),
			Threshold: fmt.Sprintf("< %d", w.cfg.Soak.MaxCrashLoopPods),
			Summary:   fmt.Sprintf("%d pod(s) in CrashLoopBackOff/restart regression (e.g. %s/%s)", len(podHealth.CrashLoopPods), podHealth.CrashLoopPods[0].Namespace, podHealth.CrashLoopPods[0].Pod),
		})
	}
	if len(podHealth.NotReadyPods) >= w.cfg.Soak.MaxNotReadyPods {
		breaches = append(breaches, ThresholdBreach{
			Metric:    "pod_not_ready",
			Observed:  fmt.Sprintf("%d pod(s)", len(podHealth.NotReadyPods)),
			Threshold: fmt.Sprintf("< %d", w.cfg.Soak.MaxNotReadyPods),
			Summary:   fmt.Sprintf("%d pod(s) failed readiness (e.g. %s/%s)", len(podHealth.NotReadyPods), podHealth.NotReadyPods[0].Namespace, podHealth.NotReadyPods[0].Pod),
		})
	}
	var firing []ActiveAlert
	for _, al := range alerts {
		if al.State == "" || strings.EqualFold(al.State, "firing") {
			firing = append(firing, al)
		}
	}
	if len(firing) >= w.cfg.Soak.MaxActiveAlerts {
		breaches = append(breaches, ThresholdBreach{
			Metric:    "active_alerts",
			Observed:  fmt.Sprintf("%d firing alert(s)", len(firing)),
			Threshold: fmt.Sprintf("< %d", w.cfg.Soak.MaxActiveAlerts),
			Summary:   fmt.Sprintf("%d active alert(s) firing (e.g. %s)", len(firing), firing[0].Name),
		})
	}
	return breaches, firing
}

func (w *Workflow) emitRegressionEscalation(ctx context.Context, rec PromotionRecord, out SoakWatchOutput, rollbackURL string) error {
	action := "Review and merge the automated rollback PR immediately to restore prior pinned digests."
	if rollbackURL == "" {
		action = "Automated rollback PR could not be opened; revert fleet manifests to prior pinned digests manually."
	}
	esc := Escalation{
		EscalationID:      fmt.Sprintf("esc-%s-%s", rec.PromotionID, w.clock.Now().UTC().Format("20060102T150405Z")),
		DeployEnv:         rec.DeployEnv,
		TargetEnvironment: rec.TargetEnvironment,
		Severity:          "urgent",
		Category:          "post_rollout_regression",
		PromotionID:       rec.PromotionID,
		PRURL:             rec.PR.URL,
		RollbackPRURL:     rollbackURL,
		Title:             fmt.Sprintf("URGENT: Post-rollout regression on %s (promotion %s)", rec.TargetEnvironment, rec.PromotionID),
		Summary:           summarizeBreaches(out.Breaches),
		Breaches:          out.Breaches,
		CorrelatedLogs:    out.CorrelatedLogs,
		CorrelatedTraces:  out.CorrelatedTraces,
		RecommendedAction: action,
		CreatedAt:         w.clock.Now(),
	}
	return w.factoryState.EmitEscalation(ctx, esc)
}

func (w *Workflow) verifyBuild(ctx context.Context, build MergedBuild) ([]DigestPin, []DigestVerification, []CheckResult, *RefusedBuild, error) {
	if len(build.Artifacts) == 0 {
		return nil, nil, nil, &RefusedBuild{
			BuildID:    build.BuildID,
			Repository: build.Repository,
			PRNumber:   build.PRNumber,
			CommitSHA:  build.CommitSHA,
			Code:       RefusalUnmappedArtifact,
			Reason:     "merged build carries no image artifacts",
		}, nil
	}

	// Fetch authoritative dev/ENV=vm checks from factory-state and merge with
	// any event-attached checks (factory-state wins on duplicate names).
	stateChecks, err := w.factoryState.GetCheckResults(ctx, build.Repository, build.CommitSHA)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("release-steward: get check results for %s@%s: %w", build.Repository, shortSHA(build.CommitSHA), err)
	}
	mergedChecks := mergeCheckResults(build.CommitSHA, build.Checks, stateChecks)

	var (
		pins          []DigestPin
		verifications []DigestVerification
	)

	for _, art := range build.Artifacts {
		rule, hasRule := w.resolveArtifactRule(build.Repository, art)
		if len(w.cfg.Artifacts) > 0 && !hasRule {
			return nil, nil, nil, &RefusedBuild{
				BuildID:    build.BuildID,
				Repository: build.Repository,
				PRNumber:   build.PRNumber,
				CommitSHA:  build.CommitSHA,
				Code:       RefusalUnmappedArtifact,
				Reason:     fmt.Sprintf("artifact %q (%s) is not mapped in deployment config", art.Component, art.Image),
			}, nil
		}

		manifestPath := art.ManifestPath
		component := art.Component
		image := art.Image
		registryHost := art.RegistryHost
		reqChecks := w.cfg.RequiredChecks
		requireSigned := w.cfg.RequireSignatures()

		if hasRule {
			if art.ManifestPath != "" && art.ManifestPath != rule.ManifestPath {
				return nil, nil, nil, &RefusedBuild{
					BuildID:    build.BuildID,
					Repository: build.Repository,
					PRNumber:   build.PRNumber,
					CommitSHA:  build.CommitSHA,
					Code:       RefusalUnmappedArtifact,
					Reason:     fmt.Sprintf("artifact %q manifest_path %q does not match configured %q", rule.Component, art.ManifestPath, rule.ManifestPath),
				}, nil
			}
			if art.Image != "" && art.Image != rule.Image {
				return nil, nil, nil, &RefusedBuild{
					BuildID:    build.BuildID,
					Repository: build.Repository,
					PRNumber:   build.PRNumber,
					CommitSHA:  build.CommitSHA,
					Code:       RefusalUnmappedArtifact,
					Reason:     fmt.Sprintf("artifact %q image %q does not match configured %q", rule.Component, art.Image, rule.Image),
				}, nil
			}
			expectedHost := rule.RegistryHost
			if expectedHost == "" {
				expectedHost = w.cfg.Zot.RegistryHost
			}
			if art.RegistryHost != "" && expectedHost != "" && art.RegistryHost != expectedHost {
				return nil, nil, nil, &RefusedBuild{
					BuildID:    build.BuildID,
					Repository: build.Repository,
					PRNumber:   build.PRNumber,
					CommitSHA:  build.CommitSHA,
					Code:       RefusalUnmappedArtifact,
					Reason:     fmt.Sprintf("artifact %q registry_host %q does not match configured %q", rule.Component, art.RegistryHost, expectedHost),
				}, nil
			}
			manifestPath = rule.ManifestPath
			component = rule.Component
			image = rule.Image
			registryHost = expectedHost
			if len(rule.RequiredChecks) > 0 {
				reqChecks = rule.RequiredChecks
			}
			if rule.RequireSigned != nil {
				requireSigned = *rule.RequireSigned
			}
		} else if registryHost == "" {
			registryHost = w.cfg.Zot.RegistryHost
		} else if w.cfg.Zot.RegistryHost != "" && registryHost != w.cfg.Zot.RegistryHost {
			return nil, nil, nil, &RefusedBuild{
				BuildID:    build.BuildID,
				Repository: build.Repository,
				PRNumber:   build.PRNumber,
				CommitSHA:  build.CommitSHA,
				Code:       RefusalUnmappedArtifact,
				Reason:     fmt.Sprintf("artifact %q registry_host %q does not match configured %q", component, registryHost, w.cfg.Zot.RegistryHost),
			}, nil
		}
		if !ValidRelativeManifestPath(manifestPath) {
			return nil, nil, nil, &RefusedBuild{
				BuildID:    build.BuildID,
				Repository: build.Repository,
				PRNumber:   build.PRNumber,
				CommitSHA:  build.CommitSHA,
				Code:       RefusalUnmappedArtifact,
				Reason:     fmt.Sprintf("artifact %q has invalid manifest_path %q", component, manifestPath),
			}, nil
		}
		if !ValidDigest(art.Digest) {
			return nil, nil, nil, &RefusedBuild{
				BuildID:    build.BuildID,
				Repository: build.Repository,
				PRNumber:   build.PRNumber,
				CommitSHA:  build.CommitSHA,
				Code:       RefusalInvalidDigest,
				Reason:     fmt.Sprintf("artifact %q digest %q must be an immutable sha256:<64 hex> digest", component, art.Digest),
			}, nil
		}

		// Verify required dev/ENV=vm checks for this commit SHA.
		if code, reason := verifyRequiredChecks(reqChecks, mergedChecks); code != "" {
			return nil, nil, nil, &RefusedBuild{
				BuildID:    build.BuildID,
				Repository: build.Repository,
				PRNumber:   build.PRNumber,
				CommitSHA:  build.CommitSHA,
				Code:       code,
				Reason:     reason,
			}, nil
		}

		// Verify signed digest exists in zot.
		ver, verr := w.zot.VerifySignedDigest(ctx, registryHost, image, art.Digest)
		if verr != nil {
			return nil, nil, nil, nil, fmt.Errorf("release-steward: verify zot digest %s@%s: %w", image, art.Digest, verr)
		}
		ver.Component = component
		if ver.RegistryHost == "" {
			ver.RegistryHost = registryHost
		}
		if !ver.Exists {
			reason := ver.Reason
			if reason == "" {
				reason = fmt.Sprintf("image %s@%s does not exist in zot", image, art.Digest)
			}
			return nil, nil, nil, &RefusedBuild{
				BuildID:    build.BuildID,
				Repository: build.Repository,
				PRNumber:   build.PRNumber,
				CommitSHA:  build.CommitSHA,
				Code:       RefusalDigestNotFoundInZot,
				Reason:     reason,
			}, nil
		}
		if requireSigned && !ver.Signed {
			reason := ver.Reason
			if reason == "" {
				reason = fmt.Sprintf("image %s@%s is missing a Forgejo/BuildKit signature in zot", image, art.Digest)
			}
			return nil, nil, nil, &RefusedBuild{
				BuildID:    build.BuildID,
				Repository: build.Repository,
				PRNumber:   build.PRNumber,
				CommitSHA:  build.CommitSHA,
				Code:       RefusalMissingDigestSignature,
				Reason:     reason,
			}, nil
		}
		if requireSigned && len(w.cfg.Zot.AllowedSigners) > 0 && !slices.Contains(w.cfg.Zot.AllowedSigners, ver.SignerIdentity) {
			return nil, nil, nil, &RefusedBuild{
				BuildID:    build.BuildID,
				Repository: build.Repository,
				PRNumber:   build.PRNumber,
				CommitSHA:  build.CommitSHA,
				Code:       RefusalUntrustedSigner,
				Reason:     fmt.Sprintf("signer %q is not in zot.allowed_signers", ver.SignerIdentity),
			}, nil
		}

		verifications = append(verifications, ver)
		pins = append(pins, DigestPin{
			Component:      component,
			ManifestPath:   manifestPath,
			Image:          image,
			Digest:         art.Digest,
			SignatureRef:   ver.SignatureRef,
			SignerIdentity: ver.SignerIdentity,
		})
	}

	return pins, verifications, checkListFromMap(mergedChecks), nil, nil
}

func (w *Workflow) resolveArtifactRule(sourceRepo string, art BuildArtifact) (ArtifactRule, bool) {
	if art.Component != "" {
		if r, ok := w.rulesByComp[art.Component]; ok {
			if r.SourceRepo == "" || r.SourceRepo == sourceRepo {
				return r, true
			}
		}
	}
	for _, r := range w.cfg.Artifacts {
		if r.SourceRepo == sourceRepo && (r.Image == art.Image || (art.Component != "" && r.Component == art.Component)) {
			return r, true
		}
	}
	return ArtifactRule{}, false
}

func (w *Workflow) evaluatePolicy(ctx context.Context, promotionID string, pins []DigestPin, checks map[string][]CheckResult, urgent bool) (PromotionPolicyDecision, error) {
	req := PromotionPolicyRequest{
		DeployEnv:         w.cfg.DeployEnv,
		TargetEnvironment: w.cfg.TargetEnvironment,
		PromotionID:       promotionID,
		Policy:            w.cfg.CanaryAutoPromote,
		Pins:              slices.Clone(pins),
		CheckResults:      checks,
		Urgent:            urgent,
	}
	decision, err := w.policy.Evaluate(ctx, req)
	if err != nil {
		return PromotionPolicyDecision{}, err
	}
	if decision.PolicyID == "" {
		decision.PolicyID = w.cfg.CanaryAutoPromote.PolicyID
	}
	// Disabled-by-default guardrail: when CanaryAutoPromote.Enabled is false,
	// human approval is unconditionally required regardless of evaluator output.
	if !w.cfg.CanaryAutoPromote.Enabled {
		decision.AllowAutoPromote = false
		decision.RequireHumanGate = true
		if decision.Reason == "" {
			decision.Reason = fmt.Sprintf("human Flux approval required (%s disabled)", decision.PolicyID)
		}
	}
	return decision, nil
}

func (w *Workflow) loadPromotion(ctx context.Context, promotionID string) (*PromotionRecord, error) {
	var (
		rec *PromotionRecord
		err error
	)
	if promotionID != "" {
		rec, err = w.factoryState.GetPromotion(ctx, promotionID)
	} else {
		rec, err = w.factoryState.GetActivePromotion(ctx, w.cfg.DeployEnv, w.cfg.TargetEnvironment)
	}
	if err != nil {
		return nil, fmt.Errorf("release-steward: load promotion %q: %w", promotionID, err)
	}
	if rec == nil {
		return nil, fmt.Errorf("release-steward: promotion %q not found", promotionID)
	}
	if rec.DeployEnv != "" && rec.DeployEnv != w.cfg.DeployEnv {
		return nil, fmt.Errorf("%w: promotion %q deploy_env %q does not match workflow %q", deliverable.ErrNotAuthorized, rec.PromotionID, rec.DeployEnv, w.cfg.DeployEnv)
	}
	if rec.TargetEnvironment != "" && rec.TargetEnvironment != w.cfg.TargetEnvironment {
		return nil, fmt.Errorf("%w: promotion %q target_environment %q does not match workflow %q", deliverable.ErrNotAuthorized, rec.PromotionID, rec.TargetEnvironment, w.cfg.TargetEnvironment)
	}
	return rec, nil
}

func (w *Workflow) isUrgentBuild(b MergedBuild) (bool, string) {
	if b.Urgent {
		return true, fmt.Sprintf("build %s flagged urgent", b.BuildID)
	}
	for _, src := range w.cfg.UrgentSources {
		if b.SourceWorkflow != "" && strings.EqualFold(b.SourceWorkflow, src) {
			return true, fmt.Sprintf("build %s from urgent workflow %q", b.BuildID, b.SourceWorkflow)
		}
	}
	for _, lbl := range b.Labels {
		for _, want := range w.cfg.UrgentLabels {
			if strings.EqualFold(lbl, want) {
				return true, fmt.Sprintf("build %s carries urgent label %q", b.BuildID, lbl)
			}
		}
	}
	return false, ""
}

func mergeCheckResults(commitSHA string, eventChecks, stateChecks []CheckResult) map[string]CheckResult {
	out := make(map[string]CheckResult, len(eventChecks)+len(stateChecks))
	for _, chk := range eventChecks {
		if chk.Name == "" {
			continue
		}
		if chk.CommitSHA != "" && commitSHA != "" && chk.CommitSHA != commitSHA {
			continue
		}
		out[chk.Name] = chk
	}
	for _, chk := range stateChecks {
		if chk.Name == "" {
			continue
		}
		if chk.CommitSHA != "" && commitSHA != "" && chk.CommitSHA != commitSHA {
			continue
		}
		out[chk.Name] = chk
	}
	return out
}

func verifyRequiredChecks(required []string, checks map[string]CheckResult) (RefusalCode, string) {
	for _, name := range required {
		chk, ok := checks[name]
		if !ok {
			return RefusalRequiredCheckMissing, fmt.Sprintf("required verification check %q is missing", name)
		}
		if !strings.EqualFold(chk.Status, "passed") {
			return RefusalRequiredCheckFailed, fmt.Sprintf("required verification check %q status is %q (%s)", name, chk.Status, defaultDash(chk.Summary))
		}
	}
	return "", ""
}

func checkListFromMap(m map[string]CheckResult) []CheckResult {
	out := make([]CheckResult, 0, len(m))
	for _, c := range m {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b CheckResult) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func sortedPinsFromMap(m map[string]DigestPin) []DigestPin {
	out := make([]DigestPin, 0, len(m))
	for _, p := range m {
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b DigestPin) int {
		return strings.Compare(a.Component, b.Component)
	})
	return out
}

func formatPromotionTitle(targetEnv string, buildCount, compCount int, urgent bool) string {
	prefix := ""
	if urgent {
		prefix = "[URGENT] "
	}
	return fmt.Sprintf("%sPromote %d verified build(s) (%d component(s)) to %s", prefix, buildCount, compCount, targetEnv)
}

func sanitizeBranchToken(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "env"
	}
	return out
}

func summarizeBreaches(breaches []ThresholdBreach) string {
	if len(breaches) == 0 {
		return "post-rollout regression detected"
	}
	parts := make([]string, 0, len(breaches))
	for _, b := range breaches {
		parts = append(parts, b.Summary)
	}
	return strings.Join(parts, "; ")
}
