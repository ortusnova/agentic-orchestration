package steward

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParseGoalsYAMLValidFullDocument(t *testing.T) {
	raw := `
---
# Node-level autonomous goal plan
schema_version: 1
node: ortus-nova
autonomy_defaults:
  default_work_class: bugfix
  allowed_work_classes: [bugfix, maintenance, spec-hygiene, docs, arch-boundary]
  require_approval_for: [ops]
  max_spawns_per_tick: 2
  max_open_prs: 4
  max_spawn_depth: 2
  failure_cooldown: 45m
  rejection_cooldown: 7d
  dry_run: false
  review_mode: criteria
goals:
  - id: goal-low-prio
    priority: 30
    status: active
    default_work_class: docs
    outcome: >-
      Keep operator runbooks aligned with
      the deployed worker-daemon flags.
    linked_changes:
      - docs-alignment
  - id: goal-paused
    priority: 1
    status: paused
    default_work_class: bugfix
    outcome: "Paused goal must never be dispatched # not a comment"
    linked_changes: [paused-change]
  - id: goal-deferred
    priority: 2
    status: deferred-followup
    default_work_class: maintenance
    outcome: 'Deferred follow-up ''quoted'' must never be dispatched'
    linked_changes: []
  - id: goal-queued
    priority: 5
    status: queued
    outcome: Inherit default_work_class from autonomy_defaults
  - id: goal-top-a
    priority: 10
    status: active
    default_work_class: bugfix
    outcome: |
      Stabilize worker-daemon placement
      and eliminate flaky retries.
    linked_changes: [placement-hardening, retry-bounds]
    repository: ortusnova/agentic-orchestration
    max_spawns: 1
  - id: goal-top-b
    priority: 10
    status: active
    default_work_class: arch-boundary
    outcome: Propose new cross-repo egress trust boundary
    linked_changes: [egress-boundary]
  - id: goal-done
    priority: 0
    status: done
    default_work_class: spec-hygiene
    outcome: Already completed goal
...
`
	doc, err := ParseGoalsYAML([]byte(raw))
	if err != nil {
		t.Fatalf("ParseGoalsYAML failed: %v", err)
	}
	if doc.SchemaVersion != 1 {
		t.Fatalf("schema_version = %d, want 1", doc.SchemaVersion)
	}
	if doc.Node != "ortus-nova" {
		t.Fatalf("node = %q, want ortus-nova", doc.Node)
	}
	if len(doc.Goals) != 7 {
		t.Fatalf("got %d goals, want 7", len(doc.Goals))
	}

	// Verify inherited default_work_class on goal-queued.
	if doc.Goals[3].ID != "goal-queued" || doc.Goals[3].DefaultWorkClass != WorkClassBugfix {
		t.Fatalf("goal-queued did not inherit default_work_class: %+v", doc.Goals[3])
	}
	// Verify quoted strings preserved '#' and escaped single quotes.
	if !strings.Contains(doc.Goals[1].Outcome, "# not a comment") {
		t.Fatalf("double-quoted # stripped unexpectedly: %q", doc.Goals[1].Outcome)
	}
	if !strings.Contains(doc.Goals[2].Outcome, "'quoted'") {
		t.Fatalf("single-quoted escape failed: %q", doc.Goals[2].Outcome)
	}
	// Verify multiline block scalars parsed cleanly.
	if doc.Goals[0].Outcome != "Keep operator runbooks aligned with the deployed worker-daemon flags." {
		t.Fatalf("folded scalar = %q", doc.Goals[0].Outcome)
	}
	if !strings.Contains(doc.Goals[4].Outcome, "Stabilize worker-daemon placement\nand eliminate flaky retries.") {
		t.Fatalf("literal scalar = %q", doc.Goals[4].Outcome)
	}

	// Priority & status filtering: only active goals, ordered by priority
	// ascending, preserving YAML order on ties (goal-top-a before goal-top-b).
	active := doc.ActiveGoalsOrdered()
	gotIDs := make([]string, 0, len(active))
	for _, g := range active {
		gotIDs = append(gotIDs, g.ID)
	}
	wantIDs := []string{"goal-top-a", "goal-top-b", "goal-low-prio"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("ActiveGoalsOrdered() = %v, want %v", gotIDs, wantIDs)
	}

	// EffectivePolicy defense in depth: arch-boundary must NEVER be in
	// AllowedWorkClasses even though raw YAML listed it there, and ops from
	// require_approval_for must require human approval.
	eff := doc.EffectivePolicy(PlannerPolicy{})
	if eff.AllowsAutonomousSpawn(WorkClassArchBoundary) {
		t.Fatal("arch-boundary must never be allowed for autonomous spawn")
	}
	if !eff.RequiresHumanApproval(WorkClassArchBoundary, nil) {
		t.Fatal("arch-boundary must always require human approval")
	}
	if !eff.RequiresHumanApproval(WorkClassOps, nil) {
		t.Fatal("ops listed in require_approval_for must require human approval")
	}
	if eff.FailureCooldown != 45*time.Minute {
		t.Fatalf("FailureCooldown = %v, want 45m", eff.FailureCooldown)
	}
	if eff.RejectionCooldown != 7*24*time.Hour {
		t.Fatalf("RejectionCooldown = %v, want 7d", eff.RejectionCooldown)
	}
	if eff.MaxSpawnsPerTick != 2 || eff.MaxOpenPRs != 4 || eff.MaxSpawnDepth != 2 {
		t.Fatalf("unexpected caps: %+v", eff)
	}
}

func TestParseGoalsYAMLFlowMappingDefaults(t *testing.T) {
	raw := `
schema_version: 1
node: homelab-dev
autonomy_defaults: {default_work_class: maintenance, max_spawns_per_tick: 1, dry_run: true}
goals:
  - id: g-flow
    priority: 1
    status: active
    outcome: Test inline flow mapping defaults
`
	doc, err := ParseGoalsYAML([]byte(raw))
	if err != nil {
		t.Fatalf("flow mapping goals.yaml failed: %v", err)
	}
	if !doc.AutonomyDefaults.DryRun || doc.AutonomyDefaults.DefaultWorkClass != WorkClassMaintenance {
		t.Fatalf("unexpected autonomy_defaults: %+v", doc.AutonomyDefaults)
	}
	if doc.Goals[0].DefaultWorkClass != WorkClassMaintenance {
		t.Fatalf("expected inherited work class maintenance, got %q", doc.Goals[0].DefaultWorkClass)
	}
}

func TestParseGoalsYAMLAcceptsJSONSubset(t *testing.T) {
	raw := `{
		"schema_version": 1,
		"node": "homelab",
		"autonomy_defaults": {"default_work_class": "maintenance", "max_spawns_per_tick": 1},
		"goals": [
			{"id": "g1", "priority": 1, "status": "active", "outcome": "Keep images pinned", "linked_changes": ["pin-images"]}
		]
	}`
	doc, err := ParseGoalsYAML([]byte(raw))
	if err != nil {
		t.Fatalf("JSON-subset goals.yaml failed: %v", err)
	}
	if doc.Node != "homelab" || len(doc.Goals) != 1 || doc.Goals[0].DefaultWorkClass != WorkClassMaintenance {
		t.Fatalf("unexpected parsed doc: %+v", doc)
	}
}

func TestParseGoalsYAMLPlainAndBlockScalarsWithApostrophesAndQuotes(t *testing.T) {
	raw := `
schema_version: 1
node: ortus-nova
goals:
  - id: g-plain
    priority: 1
    status: active
    default_work_class: bugfix
    outcome: Keep the worker's cgroup slice healthy so it doesn't thrash
  - id: g-block
    priority: 2
    status: active
    default_work_class: maintenance
    outcome: |
      Don't regress the worker's labels.
      # Literal heading inside block scalar
      Keep "unclosed quote prose intact.
    linked_changes: [c-block]
`
	doc, err := ParseGoalsYAML([]byte(raw))
	if err != nil {
		t.Fatalf("ParseGoalsYAML failed on apostrophes/block prose: %v", err)
	}
	if len(doc.Goals) != 2 {
		t.Fatalf("got %d goals, want 2", len(doc.Goals))
	}
	if doc.Goals[0].Outcome != "Keep the worker's cgroup slice healthy so it doesn't thrash" {
		t.Fatalf("unexpected plain outcome: %q", doc.Goals[0].Outcome)
	}
	if !strings.Contains(doc.Goals[1].Outcome, "# Literal heading inside block scalar") {
		t.Fatalf("block scalar lost literal # line: %q", doc.Goals[1].Outcome)
	}
	if !strings.Contains(doc.Goals[1].Outcome, `Keep "unclosed quote prose intact.`) {
		t.Fatalf("block scalar lost prose quote line: %q", doc.Goals[1].Outcome)
	}
	if !slices.Equal(doc.Goals[1].LinkedChanges, []string{"c-block"}) {
		t.Fatalf("linked_changes after block scalar = %v, want [c-block]", doc.Goals[1].LinkedChanges)
	}
}

func TestParseGoalsYAMLRejectsInvalidDocuments(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantSub string
	}{
		{
			name:    "empty",
			yaml:    "   \n# only comment\n",
			wantSub: "empty document",
		},
		{
			name: "wrong schema_version",
			yaml: `
schema_version: 2
node: ortus-nova
goals: []
`,
			wantSub: "unsupported schema_version",
		},
		{
			name: "missing node",
			yaml: `
schema_version: 1
goals: []
`,
			wantSub: "node is required",
		},
		{
			name: "invalid status",
			yaml: `
schema_version: 1
node: ortus-nova
goals:
  - id: g1
    priority: 1
    status: archived
    default_work_class: bugfix
    outcome: test
`,
			wantSub: "invalid status",
		},
		{
			name: "duplicate goal id",
			yaml: `
schema_version: 1
node: ortus-nova
goals:
  - id: dup
    priority: 1
    status: active
    default_work_class: bugfix
    outcome: one
  - id: dup
    priority: 2
    status: queued
    default_work_class: bugfix
    outcome: two
`,
			wantSub: "duplicate goal id",
		},
		{
			name: "unknown field rejected",
			yaml: `
schema_version: 1
node: ortus-nova
surprise: true
goals: []
`,
			wantSub: "unknown top-level field",
		},
		{
			name: "duplicate yaml key rejected",
			yaml: `
schema_version: 1
node: ortus-nova
node: other
goals: []
`,
			wantSub: "duplicate key",
		},
		{
			name:    "tab indentation rejected",
			yaml:    "schema_version: 1\nnode: ortus-nova\ngoals:\n\t- id: g1\n",
			wantSub: "tab characters",
		},
		{
			name: "negative priority rejected",
			yaml: `
schema_version: 1
node: ortus-nova
goals:
  - id: g1
    priority: -1
    status: active
    default_work_class: bugfix
    outcome: bad
`,
			wantSub: "priority",
		},
		{
			name: "missing priority rejected",
			yaml: `
schema_version: 1
node: ortus-nova
goals:
  - id: g1
    status: active
    default_work_class: bugfix
    outcome: missing prio
`,
			wantSub: "priority is required",
		},
		{
			name: "invalid work class rejected",
			yaml: `
schema_version: 1
node: ortus-nova
goals:
  - id: g1
    priority: 1
    status: active
    default_work_class: yolo-prod-push
    outcome: bad class
`,
			wantSub: "invalid default_work_class",
		},
		{
			name: "linked_changes path traversal rejected",
			yaml: `
schema_version: 1
node: ortus-nova
goals:
  - id: g1
    priority: 1
    status: active
    default_work_class: bugfix
    outcome: bad change
    linked_changes: ["../decisions"]
`,
			wantSub: "invalid change id",
		},
		{
			name: "invalid failure_cooldown rejected",
			yaml: `
schema_version: 1
node: ortus-nova
autonomy_defaults:
  failure_cooldown: "-10m"
goals: []
`,
			wantSub: "failure_cooldown",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseGoalsYAML([]byte(tc.yaml))
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantSub)
			}
			if !errors.Is(err, ErrInvalidGoalsYAML) {
				t.Fatalf("expected ErrInvalidGoalsYAML, got %v", err)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.wantSub)
			}
		})
	}
}
