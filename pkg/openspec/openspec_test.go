package openspec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func copyRealSchemas(t *testing.T, storeRoot string) {
	t.Helper()
	dstDir := filepath.Join(storeRoot, filepath.FromSlash(SchemaDir))
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"plan.schema.json", "breakdown.schema.json", "plan-graph.schema.json"} {
		raw, err := os.ReadFile(filepath.Join("testdata", "schemas", "planning", name))
		if err != nil {
			t.Fatalf("read testdata schema %s: %v", name, err)
		}
		if err := os.WriteFile(filepath.Join(dstDir, name), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func writeFixture(t *testing.T, root, rel, content string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func buildRealisticStore(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	copyRealSchemas(t, root)

	// Base capability spec for RENAMED fallback.
	writeFixture(t, root, "openspec/specs/core-api/spec.md", `# core-api Specification

## Requirements

### Requirement: Legacy Token Flow
All sandbox calls MUST pass through the central metering proxy.

#### Scenario: Sandbox request is metered
- **GIVEN** an active sandbox lease
- **WHEN** the sandbox sends an LLM completion request
  over the egress tunnel
- **THEN** the proxy meters tokens and forwards to the credential vault
`)

	// Plan of plans with a 3-epic chain: core-foundation <- run-supervision <- edge-ui.
	writeFixture(t, root, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: core-foundation
    depends_on: []
  - name: run-supervision
    depends_on: [core-foundation]
  - name: edge-ui
    depends_on: [run-supervision]
`)

	// Change 1: core-foundation (includes RENAMED with base fallback, REMOVED, and fenced code headings).
	writeFixture(t, root, "openspec/changes/core-foundation/proposal.md", `# Change: Core Foundation

## Why

Establish canonical metering and shared Go core libraries.

## What Changes

- Adds core library schemas.
`)
	writeFixture(t, root, "openspec/changes/core-foundation/specs/core-api/spec.md", `# core-api Delta

## ADDED Requirements

### Requirement: Deterministic Policy Evaluation
The policy evaluator MUST fail closed on invalid overlays.

`+"```markdown"+`
## ADDED Requirements

### Requirement: Fake Heading Inside Backtick Fence
This MUST NEVER be parsed as a requirement.
`+"```"+`

~~~text
### Requirement: Fake Heading Inside Tilde Fence
This MUST ALSO NEVER be parsed.
~~~

#### Scenario: Invalid overlay fails closed
- **GIVEN** a workclasses overlay with malformed paths
- **WHEN** the evaluator loads the overlay
  during startup
- **THEN** startup fails closed with an explicit error
- **AND** no fallback preset silently runs

## REMOVED Requirements

### Requirement: Obsolete Legacy Hook
Removed hook that cannot be covered.

## RENAMED Requirements

- FROM: ### Requirement: Legacy Token Flow
- TO: ### Requirement: Metered Token Flow
`)
	writeFixture(t, root, "openspec/changes/core-foundation/breakdown.yaml", `schema_version: 1
repository: agentic-orchestration
deliverables:
  - id: init-core
    title: Initialize core policy module
    kind: story
    depends_on: []
    covers:
      - "core-api#Deterministic Policy Evaluation"
      - "core-api#Metered Token Flow"
    acceptance_criteria:
      - "Policy evaluator fails closed on invalid overlays."
    notes: "Foundation story."
    delivered_by:
      - "ortusnova/agentic-orchestration#101"
  - id: init-core-v2
    title: Superseding core policy module
    kind: story
    depends_on: []
    supersedes: init-core
    covers:
      - "core-api#Deterministic Policy Evaluation"
    acceptance_criteria:
      - "Replaces init-core cleanly."
`)
	writeFixture(t, root, "openspec/changes/core-foundation/tasks.md", `## 1. Core
- [x] 1.1 Build shared Go module
- [ ] 1.2 [operator] Approve architecture lock update
- [ ] [metal] 1.3 Apply cluster ConfigMap
- [ ] Unnumbered check [operator]
`)

	// Change 2: run-supervision (nested capability path: agent-platform/run-supervision).
	writeFixture(t, root, "openspec/changes/run-supervision/specs/agent-platform/run-supervision/spec.md", `# run-supervision Delta

## MODIFIED Requirements

### Requirement: Supervision Heartbeat
Workers MUST advertise live headroom and stop polling under pressure.

#### Scenario: Pressure pauses polling
- **GIVEN** PSI exceeds the configured threshold
- **WHEN** the supervision loop ticks
- **THEN** the worker pauses new step leases
`)
	writeFixture(t, root, "openspec/changes/run-supervision/breakdown.yaml", `schema_version: 1
deliverables:
  - id: psi-gate
    title: Enforce PSI headroom gate
    kind: enabler
    repository: worker-repo
    review: criteria
    depends_on:
      - "core-foundation/init-core"
    covers:
      - "agent-platform/run-supervision#Supervision Heartbeat"
    acceptance_criteria:
      - "Worker pauses polling under PSI pressure."
`)

	// Change 3: edge-ui (transitive cross-change dep on core-foundation/init-core).
	writeFixture(t, root, "openspec/changes/edge-ui/breakdown.yaml", `schema_version: 1
deliverables:
  - id: ui-panel
    title: Render requirement details panel
    kind: story
    review: ui
    depends_on:
      - "core-foundation/init-core"
    covers: []
    acceptance_criteria:
      - "UI renders scenario steps cleanly."
`)

	// Unplanned active change and archived change (ignored).
	writeFixture(t, root, "openspec/changes/unplanned-spike/proposal.md", "# Spike\n")
	writeFixture(t, root, "openspec/changes/archive/2026-01-01-old/breakdown.yaml", "invalid: [yaml\n")

	// Goals file matching all active changes cleanly.
	writeFixture(t, root, "goals.yaml", `schema_version: 1
goals:
  - id: g1-core
    status: active
    linked_changes:
      - core-foundation
      - run-supervision
      - edge-ui
      - unplanned-spike
`)
	return root
}

func TestValidateRealisticStoreAndGraphParity(t *testing.T) {
	root := buildRealisticStore(t)

	res, err := Validate(root)
	if err != nil {
		t.Fatalf("Validate returned error: %v", err)
	}
	if !res.OK() {
		t.Fatalf("expected valid store, got errors: %+v", res.Errors)
	}
	if res.Graph == nil {
		t.Fatal("expected non-nil Graph")
	}
	if res.Graph.SchemaVersion != 3 {
		t.Fatalf("SchemaVersion = %d, want 3", res.Graph.SchemaVersion)
	}
	if !strings.HasPrefix(res.Graph.SourceDigest, "sha256:") || len(res.Graph.SourceDigest) != 7+64 {
		t.Fatalf("unexpected source_digest: %q", res.Graph.SourceDigest)
	}
	if !slices.Equal(res.Graph.UnplannedChanges, []string{"unplanned-spike"}) {
		t.Fatalf("UnplannedChanges = %v, want [unplanned-spike]", res.Graph.UnplannedChanges)
	}

	// Verify nodes: 3 epics + 4 stories = 7 nodes.
	if len(res.Graph.Nodes) != 7 {
		t.Fatalf("got %d nodes, want 7", len(res.Graph.Nodes))
	}
	byKey := map[string]GraphNode{}
	for _, n := range res.Graph.Nodes {
		byKey[n.PlanKey] = n
	}

	// Epic depths: core-foundation=0, run-supervision=1, edge-ui=2.
	if byKey["core-foundation"].Depth != 0 || byKey["run-supervision"].Depth != 1 || byKey["edge-ui"].Depth != 2 {
		t.Fatalf("unexpected epic depths: core=%d sup=%d ui=%d",
			byKey["core-foundation"].Depth, byKey["run-supervision"].Depth, byKey["edge-ui"].Depth)
	}
	if !strings.Contains(byKey["core-foundation"].Body, "## Why\n\nEstablish canonical metering") {
		t.Fatalf("epic body missing Why section: %q", byKey["core-foundation"].Body)
	}

	// Story body includes RENAMED base spec fallback text AND multi-line scenario continuation.
	initBody := byKey["core-foundation/init-core"].Body
	if !strings.Contains(initBody, "All sandbox calls MUST pass through the central metering proxy.") {
		t.Fatalf("story body missing RENAMED base spec fallback text: %q", initBody)
	}
	if !strings.Contains(initBody, "- **WHEN** the sandbox sends an LLM completion request over the egress tunnel") {
		t.Fatalf("story body missing multi-line scenario continuation: %q", initBody)
	}
	if !strings.Contains(initBody, "- **WHEN** the evaluator loads the overlay during startup") {
		t.Fatalf("story body missing multi-line delta scenario step: %q", initBody)
	}

	// Supersedes redirects dependents of core-foundation/init-core -> core-foundation/init-core-v2.
	var foundRedirect bool
	for _, b := range res.Graph.Blocks {
		if b.Blocker == "core-foundation/init-core-v2" && b.Blocked == "run-supervision/psi-gate" {
			foundRedirect = true
		}
		if b.Blocker == "core-foundation/init-core" && b.Blocked == "run-supervision/psi-gate" {
			t.Fatal("superseded story should have been redirected to replacement in blocks")
		}
	}
	if !foundRedirect {
		t.Fatalf("expected redirected block edge to init-core-v2, got %+v", res.Graph.Blocks)
	}

	// Repository inheritance & delivered_by exclusion in StoryDigest.
	meta := res.Stories["core-foundation/init-core"]
	if meta.Repository != "agentic-orchestration" || meta.Review != "human" {
		t.Fatalf("unexpected story meta: %+v", meta)
	}
	if !slices.Equal(meta.DeliveredBy, []string{"ortusnova/agentic-orchestration#101"}) {
		t.Fatalf("unexpected delivered_by: %v", meta.DeliveredBy)
	}
	// Verify StoryDigest excludes delivered_by and includes inherited repository.
	rawWithoutDelivered := map[string]any{
		"acceptance_criteria": []any{"Policy evaluator fails closed on invalid overlays."},
		"covers":              []any{"core-api#Deterministic Policy Evaluation", "core-api#Metered Token Flow"},
		"depends_on":          []any{},
		"id":                  "init-core",
		"kind":                "story",
		"notes":               "Foundation story.",
		"repository":          "agentic-orchestration",
		"title":               "Initialize core policy module",
	}
	wantBytes, err := CanonicalJSON(rawWithoutDelivered)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(wantBytes)
	wantDigest := "sha256:" + hex.EncodeToString(sum[:])
	if meta.Digest != wantDigest {
		t.Fatalf("StoryDigest = %s, want %s", meta.Digest, wantDigest)
	}

	// Verify UI /api/projects/{slug}/changes/{change}/requirements exact DTO shape.
	reqDTO, err := ChangeRequirements(root, "core-foundation")
	if err != nil {
		t.Fatalf("ChangeRequirements: %v", err)
	}
	rawDTO, err := json.Marshal(reqDTO)
	if err != nil {
		t.Fatal(err)
	}
	var parsedDTO map[string]any
	if err := json.Unmarshal(rawDTO, &parsedDTO); err != nil {
		t.Fatal(err)
	}
	if parsedDTO["change"] != "core-foundation" {
		t.Fatalf("dto.change = %v", parsedDTO["change"])
	}
	caps := parsedDTO["capabilities"].(map[string]any)
	coreReqs := caps["core-api"].([]any)
	if len(coreReqs) != 1 {
		t.Fatalf("expected 1 ADDED/MODIFIED req in core-api (fenced/removed excluded), got %d: %+v", len(coreReqs), coreReqs)
	}
	r0 := coreReqs[0].(map[string]any)
	if r0["name"] != "Deterministic Policy Evaluation" || r0["operation"] != "ADDED" {
		t.Fatalf("unexpected req DTO: %+v", r0)
	}
	// Verify nested capability path in run-supervision.
	supDTO, err := ChangeRequirements(root, "run-supervision")
	if err != nil {
		t.Fatal(err)
	}
	if len(supDTO.Capabilities["agent-platform/run-supervision"]) != 1 {
		t.Fatalf("expected nested capability agent-platform/run-supervision, got %+v", supDTO.Capabilities)
	}

	// Verify tasks.md parsing and counts.
	tasks := res.Tasks["core-foundation"]
	if len(tasks) != 4 {
		t.Fatalf("expected 4 tasks, got %d: %+v", len(tasks), tasks)
	}
	counts := CountTasks(tasks)
	if counts.Agent.Done != 1 || counts.Agent.Total != 1 || counts.Operator.Total != 2 || counts.Metal.Total != 1 {
		t.Fatalf("unexpected task counts: %+v", counts)
	}
	if tasks[3].ID != "core-foundation#L5" || tasks[3].Number != nil || tasks[3].Kind != "operator" {
		t.Fatalf("unexpected unnumbered trailing-tag task: %+v", tasks[3])
	}

	// Verify goals drift is clean.
	if res.GoalsDrift == nil || !res.GoalsDrift.Present || res.GoalsDrift.HasDrift {
		t.Fatalf("expected clean goals drift, got %+v", res.GoalsDrift)
	}
}

func TestValidationFailClosedErrors(t *testing.T) {
	hasCode := func(errs []PlanError, code string) bool {
		for _, e := range errs {
			if e.Code == code {
				return true
			}
		}
		return false
	}

	t.Run("epic_and_story_cycles", func(t *testing.T) {
		root := t.TempDir()
		copyRealSchemas(t, root)
		writeFixture(t, root, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: alpha
    depends_on: [beta]
  - name: beta
    depends_on: [alpha]
`)
		writeFixture(t, root, "openspec/changes/alpha/breakdown.yaml", `schema_version: 1
deliverables:
  - id: a1
    title: A1
    kind: story
    depends_on: [a2]
    covers: []
    acceptance_criteria: ["ok"]
  - id: a2
    title: A2
    kind: story
    depends_on: [a1]
    covers: []
    acceptance_criteria: ["ok"]
`)
		writeFixture(t, root, "openspec/changes/beta/breakdown.yaml", `schema_version: 1
deliverables:
  - id: b1
    title: B1
    kind: story
    depends_on: [b1]
    covers: []
    acceptance_criteria: ["ok"]
`)
		res, err := Validate(root)
		if err != nil {
			t.Fatal(err)
		}
		if res.OK() {
			t.Fatal("expected cycle errors")
		}
		cycleCount := 0
		for _, e := range res.Errors {
			if e.Code == "cycle" {
				cycleCount++
			}
		}
		if cycleCount != 3 {
			t.Fatalf("expected 3 cycle errors (epic cycle + a1/a2 cycle + b1 self-loop), got %d: %+v", cycleCount, res.Errors)
		}
	})

	t.Run("cross_change_not_in_plan_and_dangling_and_duplicates", func(t *testing.T) {
		root := t.TempDir()
		copyRealSchemas(t, root)
		writeFixture(t, root, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: alpha
    depends_on: [missing-change]
  - name: alpha
    depends_on: []
  - name: ghost
    depends_on: []
  - name: beta
    depends_on: []
`)
		writeFixture(t, root, "openspec/changes/alpha/breakdown.yaml", `schema_version: 1
deliverables:
  - id: s1
    title: S1
    kind: story
    depends_on: [beta/b1, nonexistent]
    covers: []
    acceptance_criteria: ["ok"]
  - id: s1
    title: S1 dup
    kind: story
    depends_on: []
    covers: []
    acceptance_criteria: ["ok"]
`)
		writeFixture(t, root, "openspec/changes/beta/breakdown.yaml", `schema_version: 1
deliverables:
  - id: b1
    title: B1
    kind: story
    depends_on: []
    covers: []
    acceptance_criteria: ["ok"]
`)
		res, err := Validate(root)
		if err != nil {
			t.Fatal(err)
		}
		for _, code := range []string{
			"duplicate_change",
			"unknown_change",
			"dangling_change_ref",
			"duplicate_id",
			"dangling_ref",
			"cross_change_not_in_plan",
		} {
			if !hasCode(res.Errors, code) {
				t.Errorf("missing expected error code %q in %+v", code, res.Errors)
			}
		}
	})

	t.Run("bad_supersedes", func(t *testing.T) {
		root := t.TempDir()
		copyRealSchemas(t, root)
		writeFixture(t, root, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: alpha
    depends_on: []
`)
		writeFixture(t, root, "openspec/changes/alpha/breakdown.yaml", `schema_version: 1
deliverables:
  - id: self-sup
    title: Self
    kind: story
    depends_on: []
    supersedes: self-sup
    covers: []
    acceptance_criteria: ["ok"]
  - id: bad-target
    title: Bad target
    kind: story
    depends_on: []
    supersedes: no-such-id
    covers: []
    acceptance_criteria: ["ok"]
  - id: cyc-a
    title: Cyc A
    kind: story
    depends_on: []
    supersedes: cyc-b
    covers: []
    acceptance_criteria: ["ok"]
  - id: cyc-b
    title: Cyc B
    kind: story
    depends_on: []
    supersedes: cyc-a
    covers: []
    acceptance_criteria: ["ok"]
`)
		res, err := Validate(root)
		if err != nil {
			t.Fatal(err)
		}
		if !hasCode(res.Errors, "bad_supersedes") {
			t.Fatalf("expected bad_supersedes errors, got %+v", res.Errors)
		}
	})

	t.Run("unknown_requirement_removed_and_fenced_headings", func(t *testing.T) {
		root := t.TempDir()
		copyRealSchemas(t, root)
		writeFixture(t, root, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: alpha
    depends_on: []
`)
		writeFixture(t, root, "openspec/changes/alpha/specs/cap/spec.md", `# cap

## ADDED Requirements

`+"```md"+`
### Requirement: Inside Fence
`+"```"+`

## REMOVED Requirements

### Requirement: Dropped Req
`)
		writeFixture(t, root, "openspec/changes/alpha/breakdown.yaml", `schema_version: 1
deliverables:
  - id: s1
    title: S1
    kind: story
    depends_on: []
    covers:
      - "cap#Inside Fence"
      - "cap#Dropped Req"
      - "missing-cap#Anything"
    acceptance_criteria: ["ok"]
`)
		res, err := Validate(root)
		if err != nil {
			t.Fatal(err)
		}
		unknownCount := 0
		for _, e := range res.Errors {
			if e.Code == "unknown_requirement" {
				unknownCount++
			}
		}
		if unknownCount != 3 {
			t.Fatalf("expected 3 unknown_requirement errors, got %d: %+v", unknownCount, res.Errors)
		}
	})

	t.Run("bad_yaml_schema_and_unsupported_version", func(t *testing.T) {
		root := t.TempDir()
		copyRealSchemas(t, root)
		writeFixture(t, root, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: bad-yaml
    depends_on: []
  - name: bad-schema
    depends_on: []
  - name: future-ver
    depends_on: []
`)
		writeFixture(t, root, "openspec/changes/bad-yaml/breakdown.yaml", "schema_version: [unclosed\n")
		writeFixture(t, root, "openspec/changes/bad-schema/breakdown.yaml", `schema_version: 1
extra_bogus_field: true
deliverables:
  - id: s1
    title: S1
    kind: story
    depends_on: []
    covers: []
    acceptance_criteria: []
    delivered_by: ["not-a-pr"]
`)
		writeFixture(t, root, "openspec/changes/future-ver/breakdown.yaml", `schema_version: 99
deliverables: []
`)
		res, err := Validate(root)
		if err != nil {
			t.Fatal(err)
		}
		for _, code := range []string{"yaml", "schema", "unsupported_version"} {
			if !hasCode(res.Errors, code) {
				t.Errorf("missing expected error code %q in %+v", code, res.Errors)
			}
		}
		// Verify PlanError JSON DTO shape includes all 6 keys.
		b, err := json.Marshal(res.Errors[0])
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		for _, k := range []string{"code", "message", "file", "change", "deliverable", "members"} {
			if _, ok := m[k]; !ok {
				t.Errorf("PlanError JSON missing key %q: %s", k, b)
			}
		}
	})

	t.Run("missing_plan_and_missing_schema", func(t *testing.T) {
		emptyRoot := t.TempDir()
		if _, err := Validate(emptyRoot); err == nil {
			t.Fatal("expected LoadError when schemas are missing")
		} else if _, ok := errors.AsType[*LoadError](err); !ok {
			t.Fatalf("expected *LoadError, got %T: %v", err, err)
		}

		noPlanRoot := t.TempDir()
		copyRealSchemas(t, noPlanRoot)
		res, err := Validate(noPlanRoot)
		if err != nil {
			t.Fatal(err)
		}
		if !hasCode(res.Errors, "missing_plan") {
			t.Fatalf("expected missing_plan error, got %+v", res.Errors)
		}

		futureSchemaRoot := t.TempDir()
		copyRealSchemas(t, futureSchemaRoot)
		writeFixture(t, futureSchemaRoot, SchemaDir+"/plan.schema.json", `{"type":"object","properties":{"schema_version":{"const":99}}}`)
		if _, err := Validate(futureSchemaRoot); err == nil {
			t.Fatal("expected LoadError when store schema_version exceeds supported version")
		} else if _, ok := errors.AsType[*LoadError](err); !ok {
			t.Fatalf("expected *LoadError, got %T: %v", err, err)
		}
	})
}

func TestDetectGoalsDrift(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "openspec/goals.yaml", `schema_version: 1
goals:
  - id: g-open
    status: active
    linked_changes:
      - active-linked
      - missing-change
  - id: g-done
    status: done
    changes:
      - stale-active
`)
	drift := DetectGoalsDrift(root, []string{"active-linked", "stale-active", "unlinked-change", "archive"})
	if !drift.Present || !drift.HasDrift {
		t.Fatalf("expected drift detected: %+v", drift)
	}
	if drift.Path == nil || *drift.Path != "openspec/goals.yaml" {
		t.Fatalf("unexpected path: %v", drift.Path)
	}
	if len(drift.MissingLinkedChanges) != 1 || drift.MissingLinkedChanges[0].Change != "missing-change" {
		t.Fatalf("unexpected missing_linked_changes: %+v", drift.MissingLinkedChanges)
	}
	if len(drift.DoneGoalActiveChanges) != 1 || drift.DoneGoalActiveChanges[0].Change != "stale-active" {
		t.Fatalf("unexpected done_goal_active_changes: %+v", drift.DoneGoalActiveChanges)
	}
	if !slices.Equal(drift.UnlinkedChanges, []string{"unlinked-change"}) {
		t.Fatalf("unexpected unlinked_changes: %v", drift.UnlinkedChanges)
	}

	// Malformed goals.yaml fails closed with HasDrift=true and Error set.
	badRoot := t.TempDir()
	writeFixture(t, badRoot, "goals.yaml", "goals: [unclosed\n")
	badDrift := DetectGoalsDrift(badRoot, []string{"c1"})
	if !badDrift.Present || !badDrift.HasDrift || badDrift.Error == "" {
		t.Fatalf("malformed goals.yaml must report drift+error: %+v", badDrift)
	}
}
