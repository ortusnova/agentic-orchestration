package steward

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

type fakePlanningStore struct {
	goals   string
	changes []ChangeSnapshot
	files   map[string][]byte
}

func (f *fakePlanningStore) ReadGoals(context.Context) ([]byte, error) {
	if f.goals == "" {
		return nil, os.ErrNotExist
	}
	return []byte(f.goals), nil
}

func (f *fakePlanningStore) ListChanges(context.Context) ([]ChangeSnapshot, error) {
	return slices.Clone(f.changes), nil
}

func (f *fakePlanningStore) ReadFile(_ context.Context, relPath string) ([]byte, error) {
	if b, ok := f.files[relPath]; ok {
		return slices.Clone(b), nil
	}
	return nil, os.ErrNotExist
}

type fakeFactoryState struct {
	state FactoryState
	err   error
}

func (f fakeFactoryState) ReadFactoryState(context.Context) (FactoryState, error) {
	return f.state, f.err
}

type fakeOpenObserve struct {
	snap ObservabilitySnapshot
	err  error
}

func (f fakeOpenObserve) QueryTelemetry(context.Context, time.Duration) (ObservabilitySnapshot, error) {
	return f.snap, f.err
}

type recordingSpawner struct {
	mu       sync.Mutex
	requests []SpawnWorkstreamRequest
	err      error
}

func (r *recordingSpawner) SpawnWorkstream(_ context.Context, req SpawnWorkstreamRequest) (SpawnWorkstreamResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return SpawnWorkstreamResult{}, r.err
	}
	r.requests = append(r.requests, req)
	return SpawnWorkstreamResult{
		WorkstreamID:    fmt.Sprintf("ws-%d-%s", len(r.requests), req.GoalID),
		WorkflowRunID:   fmt.Sprintf("run-%d", len(r.requests)),
		PlanFingerprint: req.PlanFingerprint,
		WorkClass:       req.WorkClass,
	}, nil
}

func (r *recordingSpawner) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.requests)
}

func discardSlog() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func TestComputePlanFingerprintDeterministic(t *testing.T) {
	a := ComputePlanFingerprint(FingerprintInput{
		Node:        "Ortus-Nova",
		GoalID:      "goal-1",
		ChangeID:    "autonomous-ops",
		SliceKey:    "  1.1   Add   Parser ",
		WorkClass:   WorkClassBugfix,
		Repository:  "OrtusNova/Agentic-Orchestration",
		TargetPaths: []string{"./b/file.go", "a/file.go", "b/file.go"},
	})
	b := ComputePlanFingerprint(FingerprintInput{
		Node:        "ortus-nova",
		GoalID:      "goal-1",
		ChangeID:    "autonomous-ops",
		SliceKey:    "1.1 add parser",
		WorkClass:   WorkClassBugfix,
		Repository:  "ortusnova/agentic-orchestration",
		TargetPaths: []string{"a/file.go", "b/file.go"},
	})
	if a != b {
		t.Fatalf("fingerprints should match after normalization: %q != %q", a, b)
	}
	if !strings.HasPrefix(a, "pfp-") || len(a) != 36 {
		t.Fatalf("unexpected fingerprint format: %q", a)
	}

	c := ComputePlanFingerprint(FingerprintInput{
		Node:       "ortus-nova",
		GoalID:     "goal-1",
		ChangeID:   "autonomous-ops",
		SliceKey:   "1.2 other slice",
		WorkClass:  WorkClassBugfix,
		Repository: "ortusnova/agentic-orchestration",
	})
	if a == c {
		t.Fatalf("distinct slices must produce distinct fingerprints: %q", a)
	}
}

func TestPlannerStewardPriorityStatusAntiThrashAndArchBoundaryBatching(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	goalsYAML := `
schema_version: 1
node: ortus-nova
autonomy_defaults:
  default_work_class: bugfix
  allowed_work_classes: [bugfix, maintenance, spec-hygiene]
  max_spawns_per_tick: 2
  max_open_prs: 4
  max_spawn_depth: 2
  failure_cooldown: 1h
  rejection_cooldown: 24h
goals:
  - id: goal-paused
    priority: 0
    status: paused
    default_work_class: bugfix
    outcome: Must never run while paused
    linked_changes: [change-paused]
  - id: goal-deferred
    priority: 0
    status: deferred-followup
    default_work_class: bugfix
    outcome: Must never run while deferred-followup
    linked_changes: [change-deferred]
  - id: goal-queued
    priority: 1
    status: queued
    default_work_class: bugfix
    outcome: Waiting in queue
    linked_changes: [change-queued]
  - id: goal-done
    priority: 1
    status: done
    default_work_class: bugfix
    outcome: Already done
  - id: goal-lower-prio
    priority: 20
    status: active
    default_work_class: maintenance
    outcome: Lower priority maintenance work
    linked_changes: [change-maint]
    repository: ortusnova/agentic-orchestration
  - id: goal-high-prio
    priority: 5
    status: active
    default_work_class: bugfix
    outcome: High priority autonomous delivery and boundary review
    linked_changes: [change-alpha]
    repository: ortusnova/agentic-orchestration
  - id: goal-arch
    priority: 10
    status: active
    default_work_class: arch-boundary
    outcome: Redesign multi-tenant trust plane
    linked_changes: [change-arch]
`

	// Precompute fingerprints for slices that should be suppressed by
	// factory-state / openobserve-ro anti-thrash guards.
	inFlightFP := ComputePlanFingerprint(FingerprintInput{
		Node:       "ortus-nova",
		GoalID:     "goal-high-prio",
		ChangeID:   "change-alpha",
		SliceKey:   "1.1",
		WorkClass:  WorkClassBugfix,
		Repository: "ortusnova/agentic-orchestration",
	})
	failedStateFP := ComputePlanFingerprint(FingerprintInput{
		Node:       "ortus-nova",
		GoalID:     "goal-high-prio",
		ChangeID:   "change-alpha",
		SliceKey:   "1.2",
		WorkClass:  WorkClassBugfix,
		Repository: "ortusnova/agentic-orchestration",
	})
	failedOObFP := ComputePlanFingerprint(FingerprintInput{
		Node:       "ortus-nova",
		GoalID:     "goal-high-prio",
		ChangeID:   "change-alpha",
		SliceKey:   "1.3",
		WorkClass:  WorkClassBugfix,
		Repository: "ortusnova/agentic-orchestration",
	})
	rejectedFP := ComputePlanFingerprint(FingerprintInput{
		Node:       "ortus-nova",
		GoalID:     "goal-high-prio",
		ChangeID:   "change-alpha",
		SliceKey:   "1.4",
		WorkClass:  WorkClassBugfix,
		Repository: "ortusnova/agentic-orchestration",
	})
	expiredFailFP := ComputePlanFingerprint(FingerprintInput{
		Node:       "ortus-nova",
		GoalID:     "goal-high-prio",
		ChangeID:   "change-alpha",
		SliceKey:   "1.5",
		WorkClass:  WorkClassBugfix,
		Repository: "ortusnova/agentic-orchestration",
	})

	store := &fakePlanningStore{
		goals: goalsYAML,
		changes: []ChangeSnapshot{
			{
				ID:            "change-paused",
				Path:          "openspec/changes/change-paused",
				TasksMarkdown: "- [ ] P.1 Should never dispatch\n",
			},
			{
				ID:            "change-deferred",
				Path:          "openspec/changes/change-deferred",
				TasksMarkdown: "- [ ] D.1 Should never dispatch\n",
			},
			{
				ID:            "change-queued",
				Path:          "openspec/changes/change-queued",
				TasksMarkdown: "- [ ] Q.1 Should never dispatch\n",
			},
			{
				ID:   "change-alpha",
				Path: "openspec/changes/change-alpha",
				TasksMarkdown: strings.Join([]string{
					"- [ ] 1.1 Already in-flight slice",
					"- [ ] 1.2 Recently failed in factory-state",
					"- [ ] 1.3 Recently failed in openobserve-ro",
					"- [ ] 1.4 Recently rejected slice",
					"- [ ] 1.5 Failed two hours ago (cooldown expired, eligible!)",
					"- [ ] 1.6 Clean new bugfix slice (eligible!)",
					"- [ ] 1.7 Third eligible slice capped by max_spawns_per_tick",
					"- [ ] 1.8 Update openspec/decisions/story-1/decision.json and keys.yaml",
					"- [ ] 1.9 [arch-boundary] Propose new wire protocol",
				}, "\n"),
			},
			{
				ID:            "change-arch",
				Path:          "openspec/changes/change-arch",
				TasksMarkdown: "- [ ] A.1 Split control-plane trust boundary\n",
			},
			{
				ID:            "change-maint",
				Path:          "openspec/changes/change-maint",
				TasksMarkdown: "- [ ] M.1 Maintenance slice capped after higher-priority spawns\n",
			},
		},
	}

	state := FactoryState{
		OpenPRCount: 1,
		OpenWorkstreams: []WorkstreamRecord{
			{ID: "ws-open", GoalID: "goal-high-prio", PlanFingerprint: inFlightFP, State: "running"},
		},
		RecentOutcomes: []WorkstreamOutcome{
			{PlanFingerprint: failedStateFP, Status: OutcomeFailed, FinishedAt: now.Add(-20 * time.Minute)},
			{PlanFingerprint: rejectedFP, Status: OutcomeRejected, FinishedAt: now.Add(-6 * time.Hour)},
			{PlanFingerprint: expiredFailFP, Status: OutcomeFailed, FinishedAt: now.Add(-2 * time.Hour)},
		},
	}
	oob := ObservabilitySnapshot{
		ErrorCount:    3,
		DeferralCount: 1,
		RecentFailures: []TelemetryFailure{
			{PlanFingerprint: failedOObFP, Message: "sandbox exit 1", Count: 2, LastSeen: now.Add(-15 * time.Minute)},
		},
	}

	spawner := &recordingSpawner{}
	inbox := &MemoryOperatorInbox{}
	planner := &PlannerSteward{
		Config: PlannerConfig{
			DeployEnv: "prod",
			Clock:     func() time.Time { return now },
			Logger:    discardSlog(),
		},
		Store:        store,
		FactoryState: fakeFactoryState{state: state},
		OpenObserve:  fakeOpenObserve{snap: oob},
		Spawner:      spawner,
		Inbox:        inbox,
	}

	report, err := planner.Run(context.Background(), PlannerInput{Trigger: EventGoalUpdated})
	if err != nil {
		t.Fatalf("planner.Run failed: %v", err)
	}

	// Verify active goals processed in strict priority order, and paused /
	// deferred-followup / queued / done goals skipped.
	wantActive := []string{"goal-high-prio", "goal-arch", "goal-lower-prio"}
	if !slices.Equal(report.ActiveGoalIDs, wantActive) {
		t.Fatalf("ActiveGoalIDs = %v, want %v", report.ActiveGoalIDs, wantActive)
	}
	if len(report.SkippedGoals) != 4 {
		t.Fatalf("expected 4 skipped non-active goals, got %+v", report.SkippedGoals)
	}

	// Exactly 2 autonomous slices should spawn (1.5 after expired cooldown + 1.6),
	// capped by max_spawns_per_tick=2.
	if len(report.Spawned) != 2 || spawner.count() != 2 {
		t.Fatalf("expected 2 spawns, got report=%d backend=%d: %+v", len(report.Spawned), spawner.count(), report.Spawned)
	}
	if spawner.requests[0].SliceKey != "1.5" || spawner.requests[1].SliceKey != "1.6" {
		t.Fatalf("unexpected spawned slices: %+v", spawner.requests)
	}
	if spawner.requests[0].PlanFingerprint != expiredFailFP {
		t.Fatalf("first spawned fingerprint = %q, want %q", spawner.requests[0].PlanFingerprint, expiredFailFP)
	}

	// Verify zero arch-boundary slices were ever sent to spawn_workstream.
	for _, req := range spawner.requests {
		if req.WorkClass == WorkClassArchBoundary {
			t.Fatalf("arch-boundary slice leaked to spawn_workstream: %+v", req)
		}
	}

	// Verify all 3 arch-boundary proposals (1.8 protected path, 1.9 inline tag,
	// A.1 goal default) were batched into ONE operator inbox submission.
	if len(inbox.Batches) != 1 {
		t.Fatalf("expected 1 batched inbox submission, got %d", len(inbox.Batches))
	}
	if len(inbox.Batches[0].Proposals) != 3 {
		t.Fatalf("expected 3 arch-boundary proposals in batch, got %d: %+v", len(inbox.Batches[0].Proposals), inbox.Batches[0].Proposals)
	}
	for _, prop := range inbox.Batches[0].Proposals {
		if prop.WorkClass != WorkClassArchBoundary || !prop.RequiresSignedApproval {
			t.Fatalf("proposal missing arch-boundary / signed approval metadata: %+v", prop)
		}
	}
	if report.InboxReceipt == nil || report.InboxReceipt.Accepted != 3 {
		t.Fatalf("unexpected inbox receipt: %+v", report.InboxReceipt)
	}

	// Verify exact skip reasons for every suppressed slice.
	skipReasons := make(map[string]string)
	for _, sk := range report.SkippedSlices {
		skipReasons[sk.SliceKey] = sk.Reason
	}
	wantReasons := map[string]string{
		"1.1": SkipReasonAlreadyInFlight,
		"1.2": SkipReasonFailureCooldown,
		"1.3": SkipReasonFailureCooldown,
		"1.4": SkipReasonRejectionCooldown,
		"1.7": SkipReasonMaxSpawnsPerTick,
		"M.1": SkipReasonMaxSpawnsPerTick,
	}
	for key, want := range wantReasons {
		if got := skipReasons[key]; got != want {
			t.Errorf("slice %s skip reason = %q, want %q", key, got, want)
		}
	}
}

func TestPlannerStewardDryRunAndCaps(t *testing.T) {
	now := time.Date(2026, 12, 10, 14, 0, 0, 0, time.UTC)
	goalsYAML := `
schema_version: 1
node: ortus-nova
autonomy_defaults:
  default_work_class: bugfix
  allowed_work_classes: [bugfix]
  max_spawns_per_tick: 5
  max_open_prs: 2
  max_spawn_depth: 1
goals:
  - id: goal-1
    priority: 1
    status: active
    default_work_class: bugfix
    outcome: Ship fixes
    linked_changes: [c1]
  - id: goal-2
    priority: 2
    status: active
    default_work_class: docs
    outcome: Disallowed work class under strict allowlist
  - id: goal-3
    priority: 3
    status: active
    default_work_class: arch-boundary
    outcome: Needs human signoff
`
	store := &fakePlanningStore{
		goals: goalsYAML,
		changes: []ChangeSnapshot{
			{
				ID:            "c1",
				Path:          "openspec/changes/c1",
				TasksMarkdown: "- [ ] 1.1 First fix\n- [ ] 1.2 Second fix hits max_open_prs\n",
			},
		},
	}

	spawner := &recordingSpawner{}
	inbox := &MemoryOperatorInbox{}
	planner := &PlannerSteward{
		Config: PlannerConfig{
			DeployEnv: "prod",
			Clock:     func() time.Time { return now },
			Logger:    discardSlog(),
		},
		Store:        store,
		FactoryState: fakeFactoryState{state: FactoryState{OpenPRCount: 1}},
		Spawner:      spawner,
		Inbox:        inbox,
	}

	// Dry run must perform ZERO spawns and ZERO inbox writes while reporting
	// the full planned spawns, arch-boundary proposals, and skips.
	report, err := planner.Run(context.Background(), PlannerInput{
		Trigger: "schedule",
		DryRun:  true,
	})
	if err != nil {
		t.Fatalf("dry_run failed: %v", err)
	}
	if !report.DryRun {
		t.Fatal("expected report.DryRun == true")
	}
	if spawner.count() != 0 || len(report.Spawned) != 0 {
		t.Fatalf("dry_run must not spawn: backend=%d report=%d", spawner.count(), len(report.Spawned))
	}
	if len(inbox.Batches) != 0 || report.InboxReceipt != nil {
		t.Fatalf("dry_run must not submit inbox batch: batches=%d", len(inbox.Batches))
	}
	if len(report.PlannedSpawns) != 1 || report.PlannedSpawns[0].SliceKey != "1.1" {
		t.Fatalf("expected 1 planned spawn (1.1), got %+v", report.PlannedSpawns)
	}
	if len(report.ArchBoundaryProposals) != 1 || report.ArchBoundaryProposals[0].GoalID != "goal-3" {
		t.Fatalf("expected 1 dry-run arch-boundary proposal, got %+v", report.ArchBoundaryProposals)
	}

	reasons := map[string]string{}
	for _, sk := range report.SkippedSlices {
		reasons[sk.SliceKey] = sk.Reason
	}
	if reasons["1.2"] != SkipReasonMaxOpenPRs {
		t.Fatalf("expected 1.2 skipped for max_open_prs, got %q", reasons["1.2"])
	}
	if reasons["goal:goal-2"] != SkipReasonWorkClassNotAllowed {
		t.Fatalf("expected goal-2 skipped for work_class_not_allowed, got %q", reasons["goal:goal-2"])
	}

	// ParentDepth == 1 causes child depth 2 > max_spawn_depth(1) -> skipped.
	deepReport, err := planner.Run(context.Background(), PlannerInput{
		Trigger:     EventMilestoneCompleted,
		DryRun:      true,
		ParentDepth: 1,
	})
	if err != nil {
		t.Fatalf("deep dry_run failed: %v", err)
	}
	if len(deepReport.PlannedSpawns) != 0 {
		t.Fatalf("expected 0 planned spawns when exceeding max_spawn_depth, got %+v", deepReport.PlannedSpawns)
	}
	foundDepthSkip := false
	for _, sk := range deepReport.SkippedSlices {
		if sk.SliceKey == "1.1" && sk.Reason == SkipReasonMaxSpawnDepth {
			foundDepthSkip = true
		}
	}
	if !foundDepthSkip {
		t.Fatalf("expected max_spawn_depth_exceeded skip, got %+v", deepReport.SkippedSlices)
	}
}

func TestPolicyCheckedSpawnerDirectEnforcement(t *testing.T) {
	inner := &recordingSpawner{}
	policy := EffectivePlannerPolicy{
		AllowedWorkClasses: []WorkClass{WorkClassBugfix},
		RequireApprovalFor: []WorkClass{WorkClassArchBoundary},
		MaxSpawnDepth:      2,
		MaxOpenPRs:         3,
	}
	checked := &PolicyCheckedSpawner{Policy: policy, Inner: inner}

	baseReq := SpawnWorkstreamRequest{
		DeployEnv:       "prod",
		Node:            "ortus-nova",
		GoalID:          "g1",
		SliceKey:        "1.1",
		PlanFingerprint: "pfp-0123456789abcdef0123456789abcdef",
		WorkClass:       WorkClassBugfix,
		Title:           "Fix flake",
		SpawnDepth:      1,
		CurrentOpenPRs:  1,
	}

	// Arch-boundary blocked.
	archReq := baseReq
	archReq.WorkClass = WorkClassArchBoundary
	if _, err := checked.SpawnWorkstream(context.Background(), archReq); !errors.Is(err, ErrArchBoundaryRequiresApproval) {
		t.Fatalf("expected ErrArchBoundaryRequiresApproval, got %v", err)
	}

	// Protected path blocked even with bugfix WorkClass.
	protReq := baseReq
	protReq.TargetPaths = []string{"openspec/decisions/foo/decision.json"}
	if _, err := checked.SpawnWorkstream(context.Background(), protReq); !errors.Is(err, ErrArchBoundaryRequiresApproval) {
		t.Fatalf("expected ErrArchBoundaryRequiresApproval for protected path, got %v", err)
	}

	// Disallowed WorkClass blocked.
	disallowedReq := baseReq
	disallowedReq.WorkClass = WorkClassDocs
	if _, err := checked.SpawnWorkstream(context.Background(), disallowedReq); !errors.Is(err, ErrWorkClassNotAllowed) {
		t.Fatalf("expected ErrWorkClassNotAllowed, got %v", err)
	}

	// Max spawn depth blocked.
	deepReq := baseReq
	deepReq.SpawnDepth = 3
	if _, err := checked.SpawnWorkstream(context.Background(), deepReq); !errors.Is(err, ErrMaxSpawnDepthExceeded) {
		t.Fatalf("expected ErrMaxSpawnDepthExceeded, got %v", err)
	}

	// Max open PRs blocked.
	capReq := baseReq
	capReq.CurrentOpenPRs = 3
	if _, err := checked.SpawnWorkstream(context.Background(), capReq); !errors.Is(err, ErrMaxOpenPRsReached) {
		t.Fatalf("expected ErrMaxOpenPRsReached, got %v", err)
	}

	if inner.count() != 0 {
		t.Fatalf("inner spawner must not be invoked on rejected requests, count=%d", inner.count())
	}

	// Valid request passes through.
	if _, err := checked.SpawnWorkstream(context.Background(), baseReq); err != nil {
		t.Fatalf("valid request failed: %v", err)
	}
	if inner.count() != 1 {
		t.Fatalf("expected 1 spawn, got %d", inner.count())
	}
}

func TestHTTPClientsFactoryStateAndOpenObserveRO(t *testing.T) {
	now := time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC)

	fsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("factory-state expected GET, got %s", r.Method)
		}
		if r.Header.Get("Authorization") != "Bearer fs-secret" {
			t.Errorf("missing factory-state bearer token")
		}
		_ = json.NewEncoder(w).Encode(FactoryState{
			OpenPRCount: 2,
			OpenWorkstreams: []WorkstreamRecord{
				{ID: "ws-1", PlanFingerprint: "pfp-abc", State: "running"},
			},
		})
	}))
	defer fsSrv.Close()

	fsClient := &HTTPFactoryStateClient{BaseURL: fsSrv.URL, Token: secret.New("fs-secret"), HTTP: fsSrv.Client()}
	state, err := fsClient.ReadFactoryState(context.Background())
	if err != nil {
		t.Fatalf("HTTPFactoryStateClient failed: %v", err)
	}
	if state.EffectiveOpenPRCount() != 2 || len(state.OpenWorkstreams) != 1 {
		t.Fatalf("unexpected factory state: %+v", state)
	}

	ooSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/prod/_search" {
			t.Errorf("openobserve-ro unexpected request: %s %s", r.Method, r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"hits": []map[string]any{
				{
					"level":            "error",
					"message":          "vm boot failed",
					"plan_fingerprint": "pfp-deadbeef",
					"goal_id":          "goal-1",
					"_timestamp":       float64(now.Add(-5 * time.Minute).UnixMicro()),
				},
				{
					"level":           "warn",
					"deferral_reason": "psi_mem",
				},
			},
		})
	}))
	defer ooSrv.Close()

	ooClient := &HTTPOpenObserveClient{
		BaseURL: ooSrv.URL,
		Org:     "prod",
		Stream:  "factory",
		Token:   secret.New("oo-ro-token"),
		HTTP:    ooSrv.Client(),
		Now:     func() time.Time { return now },
	}
	snap, err := ooClient.QueryTelemetry(context.Background(), time.Hour)
	if err != nil {
		t.Fatalf("HTTPOpenObserveClient failed: %v", err)
	}
	if snap.ErrorCount != 1 || snap.WarnCount != 1 || snap.DeferralCount != 1 || len(snap.RecentFailures) != 1 {
		t.Fatalf("unexpected openobserve snapshot: %+v", snap)
	}
	if snap.RecentFailures[0].PlanFingerprint != "pfp-deadbeef" {
		t.Fatalf("unexpected failure fingerprint: %+v", snap.RecentFailures[0])
	}
}

func TestPlannerStewardDuplicateInTickAndAlreadyInInbox(t *testing.T) {
	now := time.Date(2026, 12, 10, 16, 0, 0, 0, time.UTC)
	goalsYAML := `
schema_version: 1
node: ortus-nova
autonomy_defaults:
  default_work_class: bugfix
  max_spawns_per_tick: 5
goals:
  - id: g1
    priority: 1
    status: active
    default_work_class: bugfix
    outcome: Deduplicate identical slices
    linked_changes: [c-dup]
  - id: g2
    priority: 2
    status: active
    default_work_class: arch-boundary
    outcome: Already pending in inbox
`
	archFP := ComputePlanFingerprint(FingerprintInput{
		Node:      "ortus-nova",
		GoalID:    "g2",
		SliceKey:  "goal:g2",
		WorkClass: WorkClassArchBoundary,
	})
	store := &fakePlanningStore{
		goals: goalsYAML,
		changes: []ChangeSnapshot{
			{
				ID:            "c-dup",
				Path:          "openspec/changes/c-dup",
				TasksMarkdown: "- [ ] 1.1 Fix thing\n- [ ] 1.1 Fix thing\n",
			},
		},
	}
	spawner := &recordingSpawner{}
	inbox := &MemoryOperatorInbox{}
	planner := &PlannerSteward{
		Config:       PlannerConfig{DeployEnv: "prod", Clock: func() time.Time { return now }, Logger: discardSlog()},
		Store:        store,
		FactoryState: fakeFactoryState{state: FactoryState{OpenInboxFingerprints: []string{archFP}}},
		Spawner:      spawner,
		Inbox:        inbox,
	}

	report, err := planner.Run(context.Background(), PlannerInput{Trigger: "schedule"})
	if err != nil {
		t.Fatalf("planner.Run failed: %v", err)
	}
	if len(report.Spawned) != 1 || spawner.count() != 1 {
		t.Fatalf("expected exactly 1 spawn after in-tick dedup, got %d", spawner.count())
	}
	if len(inbox.Batches) != 0 {
		t.Fatalf("already-pending inbox proposal should not be re-submitted: %+v", inbox.Batches)
	}
	reasons := map[string]string{}
	for _, sk := range report.SkippedSlices {
		reasons[sk.SliceKey] = sk.Reason
	}
	if reasons["1.1"] != SkipReasonDuplicateInTick {
		t.Fatalf("expected duplicate_in_tick for second 1.1, got %q", reasons["1.1"])
	}
	if reasons["goal:g2"] != SkipReasonAlreadyInInbox {
		t.Fatalf("expected already_in_inbox for g2, got %q", reasons["goal:g2"])
	}
}

func TestOpenSpecTaskDecomposerDistinctProseTasksDoNotCollide(t *testing.T) {
	now := time.Date(2026, 12, 10, 17, 0, 0, 0, time.UTC)
	goalsYAML := `
schema_version: 1
node: ortus-nova
autonomy_defaults:
  default_work_class: test
  max_spawns_per_tick: 5
goals:
  - id: g-prose
    priority: 1
    status: active
    default_work_class: test
    outcome: Expand steward test coverage
    linked_changes: [c-prose]
`
	store := &fakePlanningStore{
		goals: goalsYAML,
		changes: []ChangeSnapshot{
			{
				ID:   "c-prose",
				Path: "openspec/changes/c-prose",
				TasksMarkdown: strings.Join([]string{
					"- [ ] Add unit tests for goals parser",
					"- [ ] Add integration tests for spec steward",
					"- [ ] parser: handle block scalar apostrophes",
					"",
				}, "\n"),
			},
		},
	}
	spawner := &recordingSpawner{}
	planner := &PlannerSteward{
		Config:       PlannerConfig{DeployEnv: "prod", Clock: func() time.Time { return now }, Logger: discardSlog()},
		Store:        store,
		FactoryState: fakeFactoryState{state: FactoryState{}},
		Spawner:      spawner,
	}
	report, err := planner.Run(context.Background(), PlannerInput{Trigger: "schedule"})
	if err != nil {
		t.Fatalf("planner.Run failed: %v", err)
	}
	if len(report.Spawned) != 3 || spawner.count() != 3 {
		t.Fatalf("expected 3 distinct tasks to spawn without false collision, got spawned=%d skipped=%+v", len(report.Spawned), report.SkippedSlices)
	}
	if spawner.requests[0].SliceKey != "Add unit tests for goals parser" {
		t.Fatalf("first prose task slice key = %q", spawner.requests[0].SliceKey)
	}
	if spawner.requests[1].SliceKey != "Add integration tests for spec steward" {
		t.Fatalf("second prose task slice key = %q", spawner.requests[1].SliceKey)
	}
	if spawner.requests[2].SliceKey != "parser" {
		t.Fatalf("colon-delimited task slice key = %q, want parser", spawner.requests[2].SliceKey)
	}
}

func TestPlannerStewardMissingGoalsYAMLDegradesCleanly(t *testing.T) {
	now := time.Date(2026, 12, 10, 18, 0, 0, 0, time.UTC)
	store := &fakePlanningStore{goals: ""} // ReadGoals returns os.ErrNotExist
	spawner := &recordingSpawner{}
	planner := &PlannerSteward{
		Config:       PlannerConfig{DeployEnv: "prod", Clock: func() time.Time { return now }, Logger: discardSlog()},
		Store:        store,
		FactoryState: fakeFactoryState{state: FactoryState{}},
		Spawner:      spawner,
	}
	report, err := planner.Run(context.Background(), PlannerInput{Trigger: "schedule"})
	if err != nil {
		t.Fatalf("planner.Run with missing goals.yaml must degrade cleanly, got %v", err)
	}
	if len(report.Spawned) != 0 || spawner.count() != 0 {
		t.Fatalf("expected zero spawns with empty goals, got %+v", report)
	}
}

func TestPlannerStewardCompactsLargeStoreSnapshotWithinHatchetLimit(t *testing.T) {
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	bulkProposal := strings.Repeat("# Proposal section\nDetails about architecture and rollout.\n", 600) // ~35 KiB
	bulkDesign := strings.Repeat("# Design section\nDetailed component diagrams and trade-offs.\n", 600) // ~36 KiB

	changes := make([]ChangeSnapshot, 0, 120)
	for i := range 60 {
		id := fmt.Sprintf("active-change-%02d", i)
		tasks := fmt.Sprintf("- [ ] %d.1 Implement slice for %s\n", i+1, id)
		changes = append(changes, ChangeSnapshot{
			ID:            id,
			Path:          "openspec/changes/" + id,
			Proposal:      bulkProposal,
			Design:        bulkDesign,
			TasksMarkdown: tasks,
			UpdatedAt:     now,
			Files: map[string][]byte{
				"proposal.md": []byte(bulkProposal),
				"design.md":   []byte(bulkDesign),
				"tasks.md":    []byte(tasks),
			},
		})
	}
	for i := range 60 {
		id := fmt.Sprintf("archived-change-%02d", i)
		changes = append(changes, ChangeSnapshot{
			ID:            id,
			Path:          "openspec/changes/archive/2026-10-01-" + id,
			Proposal:      bulkProposal,
			Design:        bulkDesign,
			TasksMarkdown: "- [x] 1.1 Done\n",
			UpdatedAt:     now,
			Archived:      true,
			ArchiveName:   "2026-10-01-" + id,
			Files: map[string][]byte{
				"proposal.md": []byte(bulkProposal),
				"design.md":   []byte(bulkDesign),
			},
		})
	}

	rawBytes, err := json.Marshal(changes)
	if err != nil {
		t.Fatalf("marshal raw changes: %v", err)
	}
	if len(rawBytes) <= 4<<20 {
		t.Fatalf("test fixture must exceed 4 MiB uncompacted to exercise gRPC ceiling, got %d bytes", len(rawBytes))
	}

	goalsYAML := `
schema_version: 1
node: ortus-nova
autonomy_defaults:
  default_work_class: bugfix
  max_spawns_per_tick: 2
goals:
  - id: g-large
    priority: 1
    status: active
    default_work_class: bugfix
    outcome: Plan cleanly on large planning stores
    linked_changes: [active-change-00]
`
	planner := &PlannerSteward{
		Config:       PlannerConfig{DeployEnv: "prod", Clock: func() time.Time { return now }, Logger: discardSlog()},
		Store:        &fakePlanningStore{goals: goalsYAML, changes: changes},
		FactoryState: fakeFactoryState{state: FactoryState{}},
	}

	snap, err := planner.LoadContext(context.Background(), PlannerInput{Trigger: "schedule"})
	if err != nil {
		t.Fatalf("LoadContext failed: %v", err)
	}
	encoded, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal PlannerSnapshot: %v", err)
	}
	if len(encoded) >= 512<<10 {
		t.Fatalf("compacted PlannerSnapshot too large: %d bytes (want < 512 KiB)", len(encoded))
	}
	if len(snap.Changes) != 60 {
		t.Fatalf("expected only 60 active changes in PlannerSnapshot, got %d", len(snap.Changes))
	}
	for _, ch := range snap.Changes {
		if ch.Archived || ch.Proposal != "" || ch.Design != "" || len(ch.Files) != 0 {
			t.Fatalf("uncompacted change leaked into PlannerSnapshot: id=%s archived=%v prop=%d design=%d files=%d",
				ch.ID, ch.Archived, len(ch.Proposal), len(ch.Design), len(ch.Files))
		}
	}

	// Verify round-tripped JSON snapshot still plans slices identically.
	var roundTripped PlannerSnapshot
	if err := json.Unmarshal(encoded, &roundTripped); err != nil {
		t.Fatalf("unmarshal PlannerSnapshot: %v", err)
	}
	plan, err := planner.PlanSlices(context.Background(), roundTripped)
	if err != nil {
		t.Fatalf("PlanSlices failed: %v", err)
	}
	if len(plan.EligibleSpawns) != 1 || plan.EligibleSpawns[0].ChangeID != "active-change-00" {
		t.Fatalf("expected 1 eligible spawn for active-change-00, got %+v", plan.EligibleSpawns)
	}
}

func TestPlannerSkipsSlicesWithoutRepositoryWhenRequired(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	goalsYAML := `schema_version: 1
node: example-node
autonomy_defaults:
  default_work_class: autonomous-feature
goals:
  - id: g-no-repo
    priority: 1
    status: active
    default_work_class: autonomous-feature
    outcome: Multi-repo goal without a single target repository
    linked_changes: [multi-repo-change]
`
	planner := &PlannerSteward{
		Config: PlannerConfig{
			DeployEnv:         "prod",
			RequireRepository: true,
			Clock:             func() time.Time { return now },
			Logger:            discardSlog(),
		},
		Store: &fakePlanningStore{
			goals: goalsYAML,
			changes: []ChangeSnapshot{{
				ID:            "multi-repo-change",
				TasksMarkdown: "- [ ] 1.1 Implement feature across repos\n",
			}},
		},
		FactoryState: fakeFactoryState{state: FactoryState{}},
	}
	snap, err := planner.LoadContext(context.Background(), PlannerInput{Trigger: "schedule"})
	if err != nil {
		t.Fatalf("LoadContext: %v", err)
	}
	plan, err := planner.PlanSlices(context.Background(), snap)
	if err != nil {
		t.Fatalf("PlanSlices: %v", err)
	}
	if len(plan.EligibleSpawns) != 0 {
		t.Fatalf("expected 0 eligible spawns when repository is missing, got %+v", plan.EligibleSpawns)
	}
	if len(plan.SkippedSlices) != 1 || plan.SkippedSlices[0].Reason != SkipReasonMissingRepository {
		t.Fatalf("expected 1 skipped slice with reason %q, got %+v", SkipReasonMissingRepository, plan.SkippedSlices)
	}
}
