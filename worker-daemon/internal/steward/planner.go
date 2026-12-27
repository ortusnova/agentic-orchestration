package steward

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Skip reasons emitted by planner-steward for deterministic auditability.
const (
	SkipReasonDuplicateInTick     = "duplicate_in_tick"
	SkipReasonAlreadyInFlight     = "already_in_flight"
	SkipReasonAlreadyInInbox      = "already_in_inbox"
	SkipReasonFailureCooldown     = "failure_cooldown"
	SkipReasonRejectionCooldown   = "rejection_cooldown"
	SkipReasonWorkClassNotAllowed = "work_class_not_allowed"
	SkipReasonMaxSpawnDepth       = "max_spawn_depth_exceeded"
	SkipReasonMaxOpenPRs          = "max_open_prs_reached"
	SkipReasonMaxSpawnsPerTick    = "max_spawns_per_tick_reached"
	SkipReasonGoalMaxSpawns       = "goal_max_spawns_reached"
	SkipReasonMissingRepository   = "missing_repository"
)

// PlannerConfig configures a PlannerSteward instance.
type PlannerConfig struct {
	DeployEnv         string
	PlanningStoreName string
	Policy            PlannerPolicy
	// RequireRepository skips autonomous slices that have no target repository
	// (preventing guaranteed-to-fail engineering: invalid repository "" runs
	// when multi-repo goals omit goal.repository).
	RequireRepository bool
	TelemetryWindow   time.Duration
	Clock             func() time.Time
	Logger            *slog.Logger
}

// PlannerInput is the trigger payload passed to a planner-steward run.
type PlannerInput struct {
	Trigger            string   `json:"trigger,omitempty"`
	DryRun             bool     `json:"dry_run,omitempty"`
	GoalIDs            []string `json:"goal_ids,omitempty"`
	ParentWorkstreamID string   `json:"parent_workstream_id,omitempty"`
	ParentDepth        int      `json:"parent_depth,omitempty"`
}

// CandidateSlice is a single unit of work proposed by a GoalDecomposer before
// anti-thrash and policy guards run.
type CandidateSlice struct {
	GoalID          string    `json:"goal_id"`
	ChangeID        string    `json:"change_id,omitempty"`
	SliceKey        string    `json:"slice_key"`
	PlanFingerprint string    `json:"plan_fingerprint,omitempty"`
	Title           string    `json:"title"`
	Description     string    `json:"description,omitempty"`
	Repository      string    `json:"repository,omitempty"`
	WorkClass       WorkClass `json:"work_class"`
	SpawnDepth      int       `json:"spawn_depth,omitempty"`
	TargetPaths     []string  `json:"target_paths,omitempty"`
	Rationale       string    `json:"rationale,omitempty"`
}

// GoalDecomposer expands an active goal into ordered candidate slices.
type GoalDecomposer interface {
	DecomposeGoal(ctx context.Context, goal Goal, changes map[string]ChangeSnapshot, state FactoryState, telemetry ObservabilitySnapshot) ([]CandidateSlice, error)
}

// SkippedGoal records why a declared goal was not dispatched during a tick.
type SkippedGoal struct {
	GoalID   string     `json:"goal_id"`
	Priority int        `json:"priority"`
	Status   GoalStatus `json:"status"`
	Reason   string     `json:"reason"`
}

// SkippedSlice records why a candidate slice was suppressed by anti-thrash or
// autonomy policy guards.
type SkippedSlice struct {
	GoalID          string     `json:"goal_id"`
	ChangeID        string     `json:"change_id,omitempty"`
	SliceKey        string     `json:"slice_key"`
	PlanFingerprint string     `json:"plan_fingerprint"`
	WorkClass       WorkClass  `json:"work_class"`
	Reason          string     `json:"reason"`
	CooldownUntil   *time.Time `json:"cooldown_until,omitempty"`
}

// PlannerSnapshot is the durable output of step 1 (planner-steward:load_context).
type PlannerSnapshot struct {
	TickID             string                 `json:"tick_id"`
	Trigger            string                 `json:"trigger"`
	DeployEnv          string                 `json:"deploy_env"`
	PlanningStore      string                 `json:"planning_store"`
	EvaluatedAt        time.Time              `json:"evaluated_at"`
	DryRun             bool                   `json:"dry_run"`
	ParentWorkstreamID string                 `json:"parent_workstream_id,omitempty"`
	ParentDepth        int                    `json:"parent_depth"`
	Goals              GoalsDocument          `json:"goals"`
	GoalFilter         []string               `json:"goal_filter,omitempty"`
	Changes            []ChangeSnapshot       `json:"changes,omitempty"`
	FactoryState       FactoryState           `json:"factory_state"`
	Telemetry          ObservabilitySnapshot  `json:"telemetry"`
	Policy             EffectivePlannerPolicy `json:"policy"`
}

// PlannerPlan is the durable output of step 2 (planner-steward:plan_slices).
type PlannerPlan struct {
	TickID                string                   `json:"tick_id"`
	Node                  string                   `json:"node"`
	DeployEnv             string                   `json:"deploy_env"`
	EvaluatedAt           time.Time                `json:"evaluated_at"`
	DryRun                bool                     `json:"dry_run"`
	BaseOpenPRs           int                      `json:"base_open_prs"`
	ActiveGoalIDs         []string                 `json:"active_goal_ids,omitempty"`
	SkippedGoals          []SkippedGoal            `json:"skipped_goals,omitempty"`
	EligibleSpawns        []SpawnWorkstreamRequest `json:"eligible_spawns,omitempty"`
	ArchBoundaryProposals []ArchBoundaryProposal   `json:"arch_boundary_proposals,omitempty"`
	SkippedSlices         []SkippedSlice           `json:"skipped_slices,omitempty"`
}

// PlannerReport is the durable output of step 3 (planner-steward:dispatch) and
// PlannerSteward.Run.
type PlannerReport struct {
	TickID                string                   `json:"tick_id"`
	Node                  string                   `json:"node"`
	DeployEnv             string                   `json:"deploy_env"`
	Trigger               string                   `json:"trigger"`
	EvaluatedAt           time.Time                `json:"evaluated_at"`
	DryRun                bool                     `json:"dry_run"`
	ActiveGoalIDs         []string                 `json:"active_goal_ids,omitempty"`
	SkippedGoals          []SkippedGoal            `json:"skipped_goals,omitempty"`
	Spawned               []SpawnWorkstreamResult  `json:"spawned,omitempty"`
	PlannedSpawns         []SpawnWorkstreamRequest `json:"planned_spawns,omitempty"`
	ArchBoundaryProposals []ArchBoundaryProposal   `json:"arch_boundary_proposals,omitempty"`
	InboxReceipt          *InboxBatchReceipt       `json:"inbox_receipt,omitempty"`
	SkippedSlices         []SkippedSlice           `json:"skipped_slices,omitempty"`
	TelemetryErrors       int                      `json:"telemetry_errors"`
	TelemetryDeferrals    int                      `json:"telemetry_deferrals"`
}

// PlannerSteward implements the generic Rung-4 planner-steward workflow.
type PlannerSteward struct {
	Config       PlannerConfig
	Store        PlanningStore
	FactoryState FactoryStateReader
	OpenObserve  OpenObserveReader
	Decomposer   GoalDecomposer
	Spawner      WorkstreamSpawner
	Inbox        OperatorInbox
}

func (p *PlannerSteward) now() time.Time {
	if p.Config.Clock != nil {
		return p.Config.Clock().UTC()
	}
	return time.Now().UTC()
}

func (p *PlannerSteward) logger() *slog.Logger {
	if p.Config.Logger != nil {
		return p.Config.Logger
	}
	return slog.Default()
}

// Run executes all three planner-steward steps in order: load_context ->
// plan_slices -> dispatch.
func (p *PlannerSteward) Run(ctx context.Context, in PlannerInput) (PlannerReport, error) {
	snap, err := p.LoadContext(ctx, in)
	if err != nil {
		return PlannerReport{}, err
	}
	plan, err := p.PlanSlices(ctx, snap)
	if err != nil {
		return PlannerReport{}, err
	}
	return p.Dispatch(ctx, snap, plan)
}

// LoadContext reads and validates goals.yaml, OpenSpec changes, factory-state,
// and openobserve-ro telemetry for a planner-steward tick.
func (p *PlannerSteward) LoadContext(ctx context.Context, in PlannerInput) (PlannerSnapshot, error) {
	if p == nil {
		return PlannerSnapshot{}, errors.New("steward: planner is nil")
	}
	if p.Store == nil {
		return PlannerSnapshot{}, errors.New("steward: planning_store is required")
	}
	if p.FactoryState == nil {
		return PlannerSnapshot{}, errors.New("steward: factory-state reader is required")
	}

	doc := GoalsDocument{SchemaVersion: GoalsSchemaVersion, Node: "default"}
	rawGoals, err := p.Store.ReadGoals(ctx)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return PlannerSnapshot{}, fmt.Errorf("steward: read goals.yaml: %w", err)
		}
	} else {
		doc, err = ParseGoalsYAML(rawGoals)
		if err != nil {
			return PlannerSnapshot{}, err
		}
	}

	changes, err := p.Store.ListChanges(ctx)
	if err != nil {
		return PlannerSnapshot{}, fmt.Errorf("steward: list planning_store changes: %w", err)
	}
	changes = compactPlannerChanges(changes)

	state, err := p.FactoryState.ReadFactoryState(ctx)
	if err != nil {
		return PlannerSnapshot{}, fmt.Errorf("steward: read factory-state: %w", err)
	}

	effPolicy := doc.EffectivePolicy(p.Config.Policy)
	if in.DryRun {
		effPolicy.DryRun = true
	}

	window := p.Config.TelemetryWindow
	if window <= 0 {
		window = max(effPolicy.FailureCooldown, effPolicy.RejectionCooldown)
		if window <= 0 {
			window = 24 * time.Hour
		}
	}

	var telemetry ObservabilitySnapshot
	if p.OpenObserve != nil {
		telemetry, err = p.OpenObserve.QueryTelemetry(ctx, window)
		if err != nil {
			return PlannerSnapshot{}, fmt.Errorf("steward: query openobserve-ro: %w", err)
		}
	}

	now := p.now()
	trigger := strings.TrimSpace(in.Trigger)
	if trigger == "" {
		trigger = "schedule"
	}
	deployEnv := strings.TrimSpace(p.Config.DeployEnv)
	if deployEnv == "" {
		deployEnv = "dev"
	}
	storeName := strings.TrimSpace(p.Config.PlanningStoreName)
	if storeName == "" {
		storeName = doc.Node
	}

	return PlannerSnapshot{
		TickID:             fmt.Sprintf("plan-%s-%d", doc.Node, now.UnixNano()),
		Trigger:            trigger,
		DeployEnv:          deployEnv,
		PlanningStore:      storeName,
		EvaluatedAt:        now,
		DryRun:             effPolicy.DryRun,
		ParentWorkstreamID: strings.TrimSpace(in.ParentWorkstreamID),
		ParentDepth:        max(0, in.ParentDepth),
		Goals:              doc,
		GoalFilter:         slices.Clone(in.GoalIDs),
		Changes:            changes,
		FactoryState:       state,
		Telemetry:          telemetry,
		Policy:             effPolicy,
	}, nil
}

// PlanSlices deterministically filters active goals in priority order,
// decomposes them into candidate slices, computes stable plan_fingerprints, and
// applies all anti-thrash and autonomy policy guards.
func (p *PlannerSteward) PlanSlices(ctx context.Context, snap PlannerSnapshot) (PlannerPlan, error) {
	if p == nil {
		return PlannerPlan{}, errors.New("steward: planner is nil")
	}
	if err := snap.Goals.Validate(); err != nil {
		return PlannerPlan{}, err
	}

	decomposer := p.Decomposer
	if decomposer == nil {
		decomposer = OpenSpecTaskDecomposer{}
	}

	plan := PlannerPlan{
		TickID:      snap.TickID,
		Node:        snap.Goals.Node,
		DeployEnv:   snap.DeployEnv,
		EvaluatedAt: snap.EvaluatedAt,
		DryRun:      snap.DryRun,
		BaseOpenPRs: snap.FactoryState.EffectiveOpenPRCount(),
	}

	// Build active change index (excluding archived changes).
	activeChanges := make(map[string]ChangeSnapshot, len(snap.Changes))
	for _, ch := range snap.Changes {
		if !ch.Archived {
			activeChanges[ch.ID] = ch
		}
	}

	// Build goal filter set if caller restricted to specific goal IDs.
	var filterSet map[string]struct{}
	if len(snap.GoalFilter) > 0 {
		filterSet = make(map[string]struct{}, len(snap.GoalFilter))
		for _, id := range snap.GoalFilter {
			filterSet[strings.TrimSpace(id)] = struct{}{}
		}
	}

	// Record all non-active goals as skipped so operators have a complete audit
	// trail proving paused/deferred-followup/queued/done goals were never
	// dispatched.
	for _, g := range snap.Goals.Goals {
		if g.Status != GoalStatusActive {
			plan.SkippedGoals = append(plan.SkippedGoals, SkippedGoal{
				GoalID:   g.ID,
				Priority: g.Priority,
				Status:   g.Status,
				Reason:   "status_" + strings.ReplaceAll(string(g.Status), "-", "_"),
			})
		}
	}

	// Build anti-thrash lookup indexes from factory-state and openobserve-ro.
	inFlightFPs := make(map[string]struct{}, len(snap.FactoryState.OpenWorkstreams))
	for _, ws := range snap.FactoryState.OpenWorkstreams {
		if ws.IsInFlight() && strings.TrimSpace(ws.PlanFingerprint) != "" {
			inFlightFPs[strings.TrimSpace(ws.PlanFingerprint)] = struct{}{}
		}
	}
	openInboxFPs := make(map[string]struct{}, len(snap.FactoryState.OpenInboxFingerprints))
	for _, fp := range snap.FactoryState.OpenInboxFingerprints {
		if trimmed := strings.TrimSpace(fp); trimmed != "" {
			openInboxFPs[trimmed] = struct{}{}
		}
	}

	latestFail := make(map[string]time.Time)
	latestReject := make(map[string]time.Time)
	for _, oc := range snap.FactoryState.RecentOutcomes {
		fp := strings.TrimSpace(oc.PlanFingerprint)
		if fp == "" || oc.FinishedAt.IsZero() {
			continue
		}
		switch oc.Status {
		case OutcomeFailed:
			if oc.FinishedAt.After(latestFail[fp]) {
				latestFail[fp] = oc.FinishedAt.UTC()
			}
		case OutcomeRejected:
			if oc.FinishedAt.After(latestReject[fp]) {
				latestReject[fp] = oc.FinishedAt.UTC()
			}
		case OutcomeCancelled, OutcomeMerged, OutcomeDelivered:
			// Non-failure terminal outcomes do not trigger failure/rejection cooldowns.
		}
	}
	for _, tf := range snap.Telemetry.RecentFailures {
		fp := strings.TrimSpace(tf.PlanFingerprint)
		if fp == "" || tf.LastSeen.IsZero() {
			continue
		}
		if tf.LastSeen.After(latestFail[fp]) {
			latestFail[fp] = tf.LastSeen.UTC()
		}
	}

	seenTickFPs := make(map[string]struct{})
	spawnedThisTick := 0
	projectedOpenPRs := plan.BaseOpenPRs
	now := snap.EvaluatedAt.UTC()

	for _, goal := range snap.Goals.ActiveGoalsOrdered() {
		if len(filterSet) > 0 {
			if _, ok := filterSet[goal.ID]; !ok {
				plan.SkippedGoals = append(plan.SkippedGoals, SkippedGoal{
					GoalID:   goal.ID,
					Priority: goal.Priority,
					Status:   goal.Status,
					Reason:   "filtered_out",
				})
				continue
			}
		}
		plan.ActiveGoalIDs = append(plan.ActiveGoalIDs, goal.ID)

		candidates, err := decomposer.DecomposeGoal(ctx, goal, activeChanges, snap.FactoryState, snap.Telemetry)
		if err != nil {
			return PlannerPlan{}, fmt.Errorf("steward: decompose goal %s: %w", goal.ID, err)
		}

		goalSpawned := 0
		for _, slice := range candidates {
			if slice.GoalID == "" {
				slice.GoalID = goal.ID
			}
			if slice.WorkClass == "" {
				slice.WorkClass = goal.DefaultWorkClass
			}
			if slice.Repository == "" {
				slice.Repository = goal.Repository
			}
			if slice.SpawnDepth <= 0 {
				slice.SpawnDepth = snap.ParentDepth + 1
			}
			if slice.PlanFingerprint == "" {
				slice.PlanFingerprint = ComputePlanFingerprint(FingerprintInput{
					Node:        snap.Goals.Node,
					GoalID:      slice.GoalID,
					ChangeID:    slice.ChangeID,
					SliceKey:    slice.SliceKey,
					WorkClass:   slice.WorkClass,
					Repository:  slice.Repository,
					TargetPaths: slice.TargetPaths,
				})
			}

			fp := slice.PlanFingerprint
			if _, dup := seenTickFPs[fp]; dup {
				plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
					GoalID:          slice.GoalID,
					ChangeID:        slice.ChangeID,
					SliceKey:        slice.SliceKey,
					PlanFingerprint: fp,
					WorkClass:       slice.WorkClass,
					Reason:          SkipReasonDuplicateInTick,
				})
				continue
			}
			seenTickFPs[fp] = struct{}{}

			if _, open := inFlightFPs[fp]; open {
				plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
					GoalID:          slice.GoalID,
					ChangeID:        slice.ChangeID,
					SliceKey:        slice.SliceKey,
					PlanFingerprint: fp,
					WorkClass:       slice.WorkClass,
					Reason:          SkipReasonAlreadyInFlight,
				})
				continue
			}

			if failAt, ok := latestFail[fp]; ok && snap.Policy.FailureCooldown > 0 {
				until := failAt.Add(snap.Policy.FailureCooldown)
				if now.Before(until) {
					plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
						GoalID:          slice.GoalID,
						ChangeID:        slice.ChangeID,
						SliceKey:        slice.SliceKey,
						PlanFingerprint: fp,
						WorkClass:       slice.WorkClass,
						Reason:          SkipReasonFailureCooldown,
						CooldownUntil:   &until,
					})
					continue
				}
			}

			if rejectAt, ok := latestReject[fp]; ok && snap.Policy.RejectionCooldown > 0 {
				until := rejectAt.Add(snap.Policy.RejectionCooldown)
				if now.Before(until) {
					plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
						GoalID:          slice.GoalID,
						ChangeID:        slice.ChangeID,
						SliceKey:        slice.SliceKey,
						PlanFingerprint: fp,
						WorkClass:       slice.WorkClass,
						Reason:          SkipReasonRejectionCooldown,
						CooldownUntil:   &until,
					})
					continue
				}
			}

			// Route arch-boundary or protected-path slices strictly to the
			// operator inbox batch — never execute them autonomously.
			if snap.Policy.RequiresHumanApproval(slice.WorkClass, slice.TargetPaths) {
				if _, alreadyBatched := openInboxFPs[fp]; alreadyBatched {
					plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
						GoalID:          slice.GoalID,
						ChangeID:        slice.ChangeID,
						SliceKey:        slice.SliceKey,
						PlanFingerprint: fp,
						WorkClass:       WorkClassArchBoundary,
						Reason:          SkipReasonAlreadyInInbox,
					})
					continue
				}
				rationale := strings.TrimSpace(slice.Rationale)
				if rationale == "" {
					if TouchesProtectedPath(slice.TargetPaths) {
						rationale = "touches protected decision or signing-key paths; requires signed human approval"
					} else {
						rationale = fmt.Sprintf("work_class %q requires signed human approval", slice.WorkClass)
					}
				}
				plan.ArchBoundaryProposals = append(plan.ArchBoundaryProposals, ArchBoundaryProposal{
					GoalID:                 slice.GoalID,
					ChangeID:               slice.ChangeID,
					SliceKey:               slice.SliceKey,
					PlanFingerprint:        fp,
					WorkClass:              WorkClassArchBoundary,
					Title:                  slice.Title,
					Description:            slice.Description,
					Repository:             slice.Repository,
					TargetPaths:            normalizeTargetPaths(slice.TargetPaths),
					Rationale:              rationale,
					RequiresSignedApproval: true,
				})
				continue
			}

			if !snap.Policy.AllowsAutonomousSpawn(slice.WorkClass) {
				plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
					GoalID:          slice.GoalID,
					ChangeID:        slice.ChangeID,
					SliceKey:        slice.SliceKey,
					PlanFingerprint: fp,
					WorkClass:       slice.WorkClass,
					Reason:          SkipReasonWorkClassNotAllowed,
				})
				continue
			}

			if p.Config.RequireRepository && strings.TrimSpace(slice.Repository) == "" {
				plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
					GoalID:          slice.GoalID,
					ChangeID:        slice.ChangeID,
					SliceKey:        slice.SliceKey,
					PlanFingerprint: fp,
					WorkClass:       slice.WorkClass,
					Reason:          SkipReasonMissingRepository,
				})
				continue
			}

			if slice.SpawnDepth > snap.Policy.MaxSpawnDepth {
				plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
					GoalID:          slice.GoalID,
					ChangeID:        slice.ChangeID,
					SliceKey:        slice.SliceKey,
					PlanFingerprint: fp,
					WorkClass:       slice.WorkClass,
					Reason:          SkipReasonMaxSpawnDepth,
				})
				continue
			}

			if projectedOpenPRs >= snap.Policy.MaxOpenPRs {
				plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
					GoalID:          slice.GoalID,
					ChangeID:        slice.ChangeID,
					SliceKey:        slice.SliceKey,
					PlanFingerprint: fp,
					WorkClass:       slice.WorkClass,
					Reason:          SkipReasonMaxOpenPRs,
				})
				continue
			}

			if goal.MaxSpawns != nil && goalSpawned >= *goal.MaxSpawns {
				plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
					GoalID:          slice.GoalID,
					ChangeID:        slice.ChangeID,
					SliceKey:        slice.SliceKey,
					PlanFingerprint: fp,
					WorkClass:       slice.WorkClass,
					Reason:          SkipReasonGoalMaxSpawns,
				})
				continue
			}

			if spawnedThisTick >= snap.Policy.MaxSpawnsPerTick {
				plan.SkippedSlices = append(plan.SkippedSlices, SkippedSlice{
					GoalID:          slice.GoalID,
					ChangeID:        slice.ChangeID,
					SliceKey:        slice.SliceKey,
					PlanFingerprint: fp,
					WorkClass:       slice.WorkClass,
					Reason:          SkipReasonMaxSpawnsPerTick,
				})
				continue
			}

			plan.EligibleSpawns = append(plan.EligibleSpawns, SpawnWorkstreamRequest{
				DeployEnv:          snap.DeployEnv,
				Node:               snap.Goals.Node,
				GoalID:             slice.GoalID,
				ChangeID:           slice.ChangeID,
				SliceKey:           slice.SliceKey,
				PlanFingerprint:    fp,
				WorkClass:          slice.WorkClass,
				Title:              slice.Title,
				Description:        slice.Description,
				Repository:         slice.Repository,
				ParentWorkstreamID: snap.ParentWorkstreamID,
				SpawnDepth:         slice.SpawnDepth,
				CurrentOpenPRs:     projectedOpenPRs,
				TargetPaths:        normalizeTargetPaths(slice.TargetPaths),
			})
			spawnedThisTick++
			goalSpawned++
			projectedOpenPRs++
		}
	}

	return plan, nil
}

// Dispatch executes a PlannerPlan: in dry_run mode it returns the full planned
// actions without spawning or mutating external state; otherwise it spawns each
// eligible autonomous child strictly through PolicyCheckedSpawner and submits
// any arch-boundary proposals as a single operator inbox batch.
func (p *PlannerSteward) Dispatch(ctx context.Context, snap PlannerSnapshot, plan PlannerPlan) (PlannerReport, error) {
	if p == nil {
		return PlannerReport{}, errors.New("steward: planner is nil")
	}

	report := PlannerReport{
		TickID:                plan.TickID,
		Node:                  plan.Node,
		DeployEnv:             plan.DeployEnv,
		Trigger:               snap.Trigger,
		EvaluatedAt:           plan.EvaluatedAt,
		DryRun:                plan.DryRun || snap.DryRun,
		ActiveGoalIDs:         slices.Clone(plan.ActiveGoalIDs),
		SkippedGoals:          slices.Clone(plan.SkippedGoals),
		PlannedSpawns:         slices.Clone(plan.EligibleSpawns),
		ArchBoundaryProposals: slices.Clone(plan.ArchBoundaryProposals),
		SkippedSlices:         slices.Clone(plan.SkippedSlices),
		TelemetryErrors:       snap.Telemetry.ErrorCount,
		TelemetryDeferrals:    snap.Telemetry.DeferralCount,
	}

	if report.DryRun {
		p.logger().Info("planner-steward dry run completed",
			slog.String("node", report.Node),
			slog.Int("planned_spawns", len(report.PlannedSpawns)),
			slog.Int("arch_boundary_proposals", len(report.ArchBoundaryProposals)),
			slog.Int("skipped_slices", len(report.SkippedSlices)),
		)
		return report, nil
	}

	if len(plan.EligibleSpawns) > 0 {
		if p.Spawner == nil {
			return PlannerReport{}, errors.New("steward: spawn_workstream backend is required")
		}
		checked := &PolicyCheckedSpawner{
			Policy: snap.Policy,
			Inner:  p.Spawner,
		}
		openPRs := plan.BaseOpenPRs
		for _, req := range plan.EligibleSpawns {
			req.CurrentOpenPRs = openPRs
			res, err := checked.SpawnWorkstream(ctx, req)
			if err != nil {
				return report, fmt.Errorf("steward: spawn_workstream goal=%s fingerprint=%s: %w", req.GoalID, req.PlanFingerprint, err)
			}
			report.Spawned = append(report.Spawned, res)
			openPRs++
		}
	}

	if len(plan.ArchBoundaryProposals) > 0 {
		if p.Inbox == nil {
			return report, errors.New("steward: operator inbox is required to batch arch-boundary proposals")
		}
		batch := InboxProposalBatch{
			BatchID:     "inbox-" + plan.TickID,
			Node:        plan.Node,
			DeployEnv:   plan.DeployEnv,
			GeneratedAt: plan.EvaluatedAt,
			Proposals:   slices.Clone(plan.ArchBoundaryProposals),
		}
		receipt, err := p.Inbox.SubmitProposalBatch(ctx, batch)
		if err != nil {
			return report, fmt.Errorf("steward: submit arch-boundary inbox batch: %w", err)
		}
		report.InboxReceipt = &receipt
	}

	p.logger().Info("planner-steward dispatch completed",
		slog.String("node", report.Node),
		slog.Int("spawned", len(report.Spawned)),
		slog.Int("arch_boundary_proposals", len(report.ArchBoundaryProposals)),
		slog.Int("skipped_slices", len(report.SkippedSlices)),
	)
	return report, nil
}

// OpenSpecTaskDecomposer is the default deterministic GoalDecomposer. It reads
// unchecked markdown tasks from each goal's linked_changes (falling back to a
// single goal-level slice when a goal has no linked_changes or no tasks.md yet).
type OpenSpecTaskDecomposer struct{}

var (
	uncheckedTaskRE      = regexp.MustCompile(`^\s*[-*]\s+\[\s\]\s+(.+)$`)
	checkedTaskRE        = regexp.MustCompile(`^\s*[-*]\s+\[[xX]\]\s+(.+)$`)
	inlineWorkClassTagRE = regexp.MustCompile(`(?i)(?:\[work_class\s*:\s*([a-z][a-z0-9-]*)\]|\(work_class\s*:\s*([a-z][a-z0-9-]*)\)|\[(arch-boundary)\])`)
	taskIDPrefixRE       = regexp.MustCompile(`^(\*\*)?([A-Za-z0-9]+(?:[.-][A-Za-z0-9]+)*)(\*\*)?([\s:.-]+)(.+)$`)
	protectedHintRE      = regexp.MustCompile(`(?i)\b(openspec/decisions(?:/[^\s` + "`" + `,;)]*)?|keys\.ya?ml|allowed_signers|decision\.json)\b`)
)

// DecomposeGoal deterministically decomposes goal into ordered CandidateSlices.
func (OpenSpecTaskDecomposer) DecomposeGoal(_ context.Context, goal Goal, changes map[string]ChangeSnapshot, _ FactoryState, _ ObservabilitySnapshot) ([]CandidateSlice, error) {
	var slicesOut []CandidateSlice
	sawAnyTasksFile := false

	for _, changeID := range goal.LinkedChanges {
		ch, ok := changes[changeID]
		if !ok || strings.TrimSpace(ch.TasksMarkdown) == "" {
			continue
		}
		sawAnyTasksFile = true
		for line := range strings.SplitSeq(strings.ReplaceAll(ch.TasksMarkdown, "\r\n", "\n"), "\n") {
			m := uncheckedTaskRE.FindStringSubmatch(line)
			if len(m) != 2 {
				continue
			}
			taskText := strings.TrimSpace(m[1])
			wc := goal.DefaultWorkClass
			if wm := inlineWorkClassTagRE.FindStringSubmatch(taskText); len(wm) > 0 {
				for _, group := range wm[1:] {
					if group != "" {
						cand := WorkClass(strings.ToLower(strings.TrimSpace(group)))
						if cand.Valid() {
							wc = cand
						}
						break
					}
				}
			}
			targetPaths := extractProtectedPathHints(taskText)
			if len(targetPaths) > 0 {
				wc = WorkClassArchBoundary
			}

			sliceKey := extractTaskSliceKey(taskText)
			slicesOut = append(slicesOut, CandidateSlice{
				GoalID:      goal.ID,
				ChangeID:    changeID,
				SliceKey:    sliceKey,
				Title:       taskText,
				Description: fmt.Sprintf("Goal %s (%s): %s", goal.ID, changeID, goal.Outcome),
				Repository:  goal.Repository,
				WorkClass:   wc,
				TargetPaths: targetPaths,
			})
		}
	}

	if len(slicesOut) == 0 && !sawAnyTasksFile {
		title := goal.Title
		if title == "" {
			title = goal.Outcome
		}
		targetPaths := extractProtectedPathHints(goal.Outcome + " " + goal.Notes)
		wc := goal.DefaultWorkClass
		if len(targetPaths) > 0 {
			wc = WorkClassArchBoundary
		}
		slicesOut = append(slicesOut, CandidateSlice{
			GoalID:      goal.ID,
			SliceKey:    "goal:" + goal.ID,
			Title:       title,
			Description: goal.Outcome,
			Repository:  goal.Repository,
			WorkClass:   wc,
			TargetPaths: targetPaths,
		})
	}
	return slicesOut, nil
}

func extractTaskSliceKey(taskText string) string {
	pm := taskIDPrefixRE.FindStringSubmatch(taskText)
	if len(pm) != 6 || len(pm[2]) > 32 {
		return taskText
	}
	id := pm[2]
	sep := pm[4]
	bolded := pm[1] == "**" && pm[3] == "**"
	// Treat the leading token as a structured task ID only when it contains a
	// digit (e.g. 1.1, P.1, A.1, T-42) or is explicitly formatted with bold or
	// a colon delimiter (e.g. **parser**: ... or parser: ...). Plain prose
	// tasks starting with ordinary words ("Add unit tests", "Add docs") keep
	// their full task text as the slice key to prevent false deduplication.
	if strings.ContainsAny(id, "0123456789") || bolded || strings.Contains(sep, ":") {
		return id
	}
	return taskText
}

// compactPlannerChanges strips archived changes and bulky markdown/file blobs
// (proposal, design, raw Files map) from PlannerSnapshot.Changes so the
// durable Hatchet step output stays well within Hatchet's gRPC message limit
// even for large planning stores. PlanSlices and OpenSpecTaskDecomposer only
// consume active changes and their tasks.md content.
func compactPlannerChanges(changes []ChangeSnapshot) []ChangeSnapshot {
	if len(changes) == 0 {
		return nil
	}
	out := make([]ChangeSnapshot, 0, len(changes))
	for _, ch := range changes {
		if ch.Archived {
			continue
		}
		out = append(out, ChangeSnapshot{
			ID:            ch.ID,
			Path:          ch.Path,
			TasksMarkdown: ch.TasksMarkdown,
			UpdatedAt:     ch.UpdatedAt,
			SupersededBy:  ch.SupersededBy,
		})
	}
	return out
}

func extractProtectedPathHints(text string) []string {
	matches := protectedHintRE.FindAllString(text, -1)
	if len(matches) == 0 {
		return nil
	}
	return normalizeTargetPaths(matches)
}
