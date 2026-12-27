package openspec

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSupersedesInducedCycleAndMultiHopLineage(t *testing.T) {
	t.Run("supersedes_induced_cycle_fails_closed", func(t *testing.T) {
		root := t.TempDir()
		copyRealSchemas(t, root)
		writeFixture(t, root, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: alpha
    depends_on: []
`)
		// s1 -> s0, s2 supersedes s0, s2 -> s1 creates effective cycle s1 -> s2 -> s1.
		writeFixture(t, root, "openspec/changes/alpha/breakdown.yaml", `schema_version: 1
deliverables:
  - id: s0
    title: S0
    kind: story
    depends_on: []
    covers: []
    acceptance_criteria: ["ok"]
  - id: s1
    title: S1
    kind: story
    depends_on: [s0]
    covers: []
    acceptance_criteria: ["ok"]
  - id: s2
    title: S2
    kind: story
    supersedes: s0
    depends_on: [s1]
    covers: []
    acceptance_criteria: ["ok"]
`)
		res, err := Validate(root)
		if err != nil {
			t.Fatalf("Validate error: %v", err)
		}
		if res.OK() {
			t.Fatal("expected supersedes-induced cycle to fail validation")
		}
		foundCycle := false
		for _, e := range res.Errors {
			if e.Code == "cycle" {
				foundCycle = true
			}
		}
		if !foundCycle {
			t.Fatalf("expected cycle error, got: %+v", res.Errors)
		}
	})

	t.Run("multi_hop_lineage_end_chain", func(t *testing.T) {
		replacedBy := map[string]string{
			"alpha/s1": "alpha/s2",
			"alpha/s2": "alpha/s3",
		}
		if got := LineageEnd(replacedBy, "alpha/s1", "alpha/other"); got != "alpha/s3" {
			t.Fatalf("LineageEnd(s1) = %q, want alpha/s3", got)
		}
		if got := LineageEnd(replacedBy, "alpha/s1", "alpha/s3"); got != "alpha/s2" {
			t.Fatalf("LineageEnd(s1, stop=s3) = %q, want alpha/s2", got)
		}
		// Multi-hop supersedes cycle: s0 <- s2 <- s3, s1 -> s0, s3 -> s1.
		root := t.TempDir()
		copyRealSchemas(t, root)
		writeFixture(t, root, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: alpha
    depends_on: []
`)
		writeFixture(t, root, "openspec/changes/alpha/breakdown.yaml", `schema_version: 1
deliverables:
  - id: s0
    title: S0
    kind: story
    depends_on: []
    covers: []
    acceptance_criteria: ["ok"]
  - id: s1
    title: S1
    kind: story
    depends_on: [s0]
    covers: []
    acceptance_criteria: ["ok"]
  - id: s2
    title: S2
    kind: story
    supersedes: s0
    depends_on: []
    covers: []
    acceptance_criteria: ["ok"]
  - id: s3
    title: S3
    kind: story
    supersedes: s2
    depends_on: [s1]
    covers: []
    acceptance_criteria: ["ok"]
`)
		res, err := Validate(root)
		if err != nil {
			t.Fatalf("Validate error: %v", err)
		}
		if res.OK() {
			t.Fatal("expected multi-hop supersedes-induced cycle to fail validation")
		}
		foundCycle := false
		for _, e := range res.Errors {
			if e.Code == "cycle" {
				foundCycle = true
			}
		}
		if !foundCycle {
			t.Fatalf("expected cycle error, got: %+v", res.Errors)
		}
	})

	t.Run("supersedes_induced_cross_change_violation", func(t *testing.T) {
		root := t.TempDir()
		copyRealSchemas(t, root)
		// beta depends on alpha, gamma is independent.
		// beta/b1 depends on alpha/a0, which is superseded by gamma/g1.
		// Effective dep beta/b1 -> gamma/g1 is NOT ordered in plan.yaml.
		writeFixture(t, root, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: alpha
    depends_on: []
  - name: beta
    depends_on: [alpha]
  - name: gamma
    depends_on: []
`)
		writeFixture(t, root, "openspec/changes/alpha/breakdown.yaml", `schema_version: 1
deliverables:
  - id: a0
    title: A0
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
    depends_on: [alpha/a0]
    covers: []
    acceptance_criteria: ["ok"]
`)
		writeFixture(t, root, "openspec/changes/gamma/breakdown.yaml", `schema_version: 1
deliverables:
  - id: g1
    title: G1
    kind: story
    supersedes: alpha/a0
    depends_on: []
    covers: []
    acceptance_criteria: ["ok"]
`)
		res, err := Validate(root)
		if err != nil {
			t.Fatalf("Validate error: %v", err)
		}
		foundCross := false
		for _, e := range res.Errors {
			if e.Code == "cross_change_not_in_plan" {
				foundCross = true
			}
		}
		if !foundCross {
			t.Fatalf("expected cross_change_not_in_plan error, got: %+v", res.Errors)
		}
	})

	t.Run("dag_depths_fails_closed_on_cycle", func(t *testing.T) {
		depths, cycle := dagDepths(
			[]string{"a/s1", "a/s2"},
			map[string][]string{"a/s1": {"a/s2"}, "a/s2": {"a/s1"}},
		)
		if depths != nil || len(cycle) != 2 {
			t.Fatalf("expected cycle detection in dagDepths, got depths=%v cycle=%v", depths, cycle)
		}
	})
}

func TestPathTraversalRejected(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	writeFixture(t, outside, "spec.md", "## Requirements\n\n### Requirement: Secret\nLeaked\n")
	writeFixture(t, root, "openspec/specs/valid-cap/spec.md", "## Requirements\n\n### Requirement: Safe\nOK\n")
	writeFixture(t, root, "openspec/specs/nested/cap/spec.md", "## Requirements\n\n### Requirement: Nested\nOK\n")
	writeFixture(t, root, "openspec/changes/good-change/specs/cap/spec.md", "## ADDED Requirements\n\n### Requirement: Good\nOK\n")

	badChanges := []string{
		"",
		".",
		"..",
		"../outside",
		"good-change/../../outside",
		"a/b",
		`a\b`,
		"/etc/passwd",
		"bad\x00name",
	}
	for _, ch := range badChanges {
		if _, err := ChangeRequirements(root, ch); err == nil {
			t.Errorf("ChangeRequirements(%q) succeeded, want error", ch)
		}
		if _, err := RequirementNames(root, ch); err == nil {
			t.Errorf("RequirementNames(%q) succeeded, want error", ch)
		}
		if _, err := RenamedFrom(root, ch); err == nil {
			t.Errorf("RenamedFrom(%q) succeeded, want error", ch)
		}
		if _, err := ReadTasks(root, ch); err == nil {
			t.Errorf("ReadTasks(%q) succeeded, want error", ch)
		}
	}

	badCapabilities := []string{
		"",
		".",
		"..",
		"../secret",
		"valid-cap/../../outside",
		"/etc/passwd",
		"/valid-cap",
		"valid-cap/",
		"a//b",
		`a\b`,
		"bad\x00cap",
	}
	for _, capPath := range badCapabilities {
		if _, err := MainRequirementDetails(root, capPath); err == nil {
			t.Errorf("MainRequirementDetails(%q) succeeded, want error", capPath)
		}
	}

	// Valid change and nested capability must still work.
	if resp, err := ChangeRequirements(root, "good-change"); err != nil || len(resp.Capabilities["cap"]) != 1 {
		t.Fatalf("valid ChangeRequirements failed: resp=%+v err=%v", resp, err)
	}
	if reqs, err := MainRequirementDetails(root, "nested/cap"); err != nil || len(reqs) != 1 || reqs[0].Name != "Nested" {
		t.Fatalf("valid nested MainRequirementDetails failed: reqs=%+v err=%v", reqs, err)
	}

	// Symlink escaping storeRoot must also fail closed.
	symlinkSpec := filepath.Join(root, "openspec", "specs", "evil-link")
	if err := os.Symlink(outside, symlinkSpec); err != nil {
		t.Skipf("symlink creation unsupported: %v", err)
	}
	if _, err := MainRequirementDetails(root, "evil-link"); err == nil {
		t.Fatal("MainRequirementDetails followed symlink escaping storeRoot")
	}
	symlinkChange := filepath.Join(root, "openspec", "changes", "evil-change")
	if err := os.Symlink(outside, symlinkChange); err != nil {
		t.Skipf("symlink creation unsupported: %v", err)
	}
	if _, err := ChangeRequirements(root, "evil-change"); err == nil {
		t.Fatal("ChangeRequirements followed symlink escaping storeRoot")
	}

	// File-level symlinks inside a valid change directory must also fail closed.
	writeFixture(t, outside, "secret-tasks.md", "- [ ] 1.1 Leaked secret task\n")
	nestedCapDir := filepath.Join(root, "openspec", "changes", "symlink-file-change", "specs", "cap")
	if err := os.MkdirAll(nestedCapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "spec.md"), filepath.Join(nestedCapDir, "spec.md")); err != nil {
		t.Skipf("symlink creation unsupported: %v", err)
	}
	if _, err := ChangeRequirements(root, "symlink-file-change"); err == nil {
		t.Fatal("ChangeRequirements followed file-level symlink spec.md escaping storeRoot")
	}
	if _, err := RequirementNames(root, "symlink-file-change"); err == nil {
		t.Fatal("RequirementNames followed file-level symlink spec.md escaping storeRoot")
	}
	if _, err := RenamedFrom(root, "symlink-file-change"); err == nil {
		t.Fatal("RenamedFrom followed file-level symlink spec.md escaping storeRoot")
	}
	if err := os.Symlink(filepath.Join(outside, "secret-tasks.md"), filepath.Join(root, "openspec", "changes", "symlink-file-change", "tasks.md")); err != nil {
		t.Skipf("symlink creation unsupported: %v", err)
	}
	if _, err := ReadTasks(root, "symlink-file-change"); err == nil {
		t.Fatal("ReadTasks followed file-level symlink tasks.md escaping storeRoot")
	}
}

func TestInlineBacktickCodeNotTreatedAsFence(t *testing.T) {
	tasksMD := "# Tasks\n\n" +
		"```inline code span```\n" +
		"- [ ] 1.1 Task after inline triple backticks\n" +
		"- [x] 1.2 Second task\n"
	items := ParseTasks(tasksMD, "demo")
	if len(items) != 2 {
		t.Fatalf("inline backtick line swallowed subsequent tasks: got %d (%+v), want 2", len(items), items)
	}

	specMD := "# cap\n\n## ADDED Requirements\n\n" +
		"```inline code```\n\n" +
		"### Requirement: After Inline Backticks\nMust still be parsed.\n"
	headers := parseDeltaHeaders(specMD)
	if len(headers) != 1 || headers[0].name != "After Inline Backticks" {
		t.Fatalf("inline backtick line swallowed requirement header: got %+v", headers)
	}
}

func TestParseTasksFencesAndNeutralTags(t *testing.T) {
	md := `# Tasks

- [x] 1.1 Implement parser
- [ ] 1.2 [operator] Approve rollout
- [ ] [infra] 1.3 Provision bucket
- [ ] Verify alert routing [manual]
- [ ] Review [docs](https://example.com/docs)

` + "```markdown" + `
- [ ] 9.1 Fake task inside backtick fence
- [x] [operator] Another fake task
` + "```" + `

~~~text
- [ ] 9.2 Fake task inside tilde fence
~~~

- [ ] 1.4 Final verification
`
	items := ParseTasks(md, "demo")
	if len(items) != 6 {
		t.Fatalf("got %d tasks, want 6: %+v", len(items), items)
	}
	wantKinds := []string{"agent", "operator", "infra", "manual", "agent", "agent"}
	for i, want := range wantKinds {
		if items[i].Kind != want {
			t.Errorf("items[%d].Kind = %q, want %q (text=%q)", i, items[i].Kind, want, items[i].Text)
		}
	}
	if items[2].Text != "Provision bucket" {
		t.Errorf("items[2].Text = %q, want Provision bucket", items[2].Text)
	}
	if items[4].Text != "Review [docs](https://example.com/docs)" {
		t.Errorf("markdown link misparsed as tag: %q", items[4].Text)
	}
	if items[5].Line != 18 {
		t.Errorf("items[5].Line = %d, want 18", items[5].Line)
	}
	counts := CountTasks(items)
	if counts.Agent.Total != 3 || counts.Agent.Done != 1 {
		t.Errorf("unexpected agent counts: %+v", counts.Agent)
	}
	if counts.Operator.Total != 1 || counts.ByKind["infra"].Total != 1 || counts.ByKind["manual"].Total != 1 {
		t.Errorf("unexpected ByKind counts: %+v", counts)
	}
}

func TestDuplicateYAMLKeysRejected(t *testing.T) {
	root := t.TempDir()
	copyRealSchemas(t, root)
	writeFixture(t, root, "openspec/plan.yaml", `schema_version: 1
schema_version: 1
changes:
  - name: alpha
    depends_on: []
`)
	writeFixture(t, root, "openspec/changes/alpha/breakdown.yaml", `schema_version: 1
deliverables:
  - id: s1
    title: First
    title: Duplicate
    kind: story
    depends_on: []
    covers: []
    acceptance_criteria: ["ok"]
`)
	res, err := Validate(root)
	if err != nil {
		t.Fatalf("Validate error: %v", err)
	}
	if res.OK() {
		t.Fatal("expected duplicate YAML mapping keys to fail closed")
	}
	dupErrors := 0
	for _, e := range res.Errors {
		if e.Code == "yaml" && strings.Contains(e.Message, "duplicate mapping key") {
			dupErrors++
		}
	}
	if dupErrors < 2 {
		t.Fatalf("expected duplicate mapping key errors for both plan.yaml and breakdown.yaml, got: %+v", res.Errors)
	}
}

func TestRenamedToWithoutFromAndScenarioFences(t *testing.T) {
	spec := `# api Delta

## ADDED Requirements

### Requirement: Structured Output
The API MUST return JSON.

#### Scenario: JSON payload preserved
- **GIVEN** a client requests JSON
- **THEN** the response body matches:
` + "```json" + `
{
  "status": "ok",
  "note": "### Requirement: Not a requirement"
}
` + "```" + `
- **AND** the HTTP status is 200

## RENAMED Requirements

- TO: ### Requirement: Orphan Rename Target
- FROM: ### Requirement: Old Name
- TO: ### Requirement: Valid New Name
- TO: ### Requirement: Second Stray Target
`
	headers := parseDeltaHeaders(spec)
	var renamed []string
	for _, h := range headers {
		if h.operation == "RENAMED" {
			renamed = append(renamed, h.name)
		}
	}
	if len(renamed) != 1 || renamed[0] != "Valid New Name" {
		t.Fatalf("parseDeltaHeaders RENAMED = %v, want [Valid New Name]", renamed)
	}

	details := ParseDeltaDetails(spec)
	if len(details) != 1 || len(details[0].Scenarios) != 1 {
		t.Fatalf("unexpected details: %+v", details)
	}
	steps := details[0].Scenarios[0].Steps
	if len(steps) != 3 {
		t.Fatalf("expected 3 steps, got %d: %+v", len(steps), steps)
	}
	if !strings.Contains(steps[1].Text, "```json") || !strings.Contains(steps[1].Text, `"status": "ok"`) {
		t.Fatalf("fenced code block inside scenario was not preserved: %q", steps[1].Text)
	}
	if steps[2].Keyword != "AND" || steps[2].Text != "the HTTP status is 200" {
		t.Fatalf("step after fenced code block corrupted: %+v", steps[2])
	}
}

func TestSchemasDefaultPlanGraphVersion(t *testing.T) {
	var nilSchemas *Schemas
	if got := nilSchemas.Version("plan-graph"); got != SupportedVersions()["plan-graph"] || got != 3 {
		t.Fatalf("nilSchemas.Version(plan-graph) = %d, want 3", got)
	}
	empty := &Schemas{versions: map[string]int{}}
	if got := empty.Version("plan-graph"); got != 3 {
		t.Fatalf("empty.Version(plan-graph) = %d, want 3", got)
	}
}

func TestGoalsTerminalStatusesAndDuplicateIDs(t *testing.T) {
	t.Run("terminal_non_done_statuses_not_drift", func(t *testing.T) {
		root := t.TempDir()
		writeFixture(t, root, "goals.yaml", `schema_version: 1
goals:
  - id: g-active
    status: active
    linked_changes: [c-active]
  - id: g-cancelled
    status: cancelled
    linked_changes: [c-gone-1]
  - id: g-deferred
    status: deferred
    linked_changes: [c-gone-2]
  - id: g-superseded
    status: superseded
    linked_changes: [c-gone-3]
`)
		drift := DetectGoalsDrift(root, []string{"c-active"})
		if !drift.Present || drift.HasDrift || drift.Error != "" {
			t.Fatalf("expected zero drift for cancelled/deferred/superseded goals, got: %+v", drift)
		}
	})

	t.Run("duplicate_goal_id_rejected", func(t *testing.T) {
		root := t.TempDir()
		writeFixture(t, root, "goals.yaml", `schema_version: 1
goals:
  - id: g-dup
    status: active
    linked_changes: [c1]
  - id: g-dup
    status: active
    linked_changes: [c2]
`)
		drift := DetectGoalsDrift(root, []string{"c1", "c2"})
		if !drift.Present || !drift.HasDrift || !strings.Contains(drift.Error, "duplicate goal id") {
			t.Fatalf("expected duplicate goal id error, got: %+v", drift)
		}
	})

	t.Run("duplicate_yaml_key_in_goals_rejected", func(t *testing.T) {
		root := t.TempDir()
		writeFixture(t, root, "goals.yaml", `schema_version: 1
goals:
  - id: g1
    status: active
    status: done
    linked_changes: [c1]
`)
		drift := DetectGoalsDrift(root, []string{"c1"})
		if !drift.Present || !drift.HasDrift || !strings.Contains(drift.Error, "duplicate mapping key") {
			t.Fatalf("expected duplicate mapping key error in goals.yaml, got: %+v", drift)
		}
	})
}
