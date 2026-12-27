package openspec

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const maxFuzzOpenspecBytes = 64 << 10

func FuzzParsePlanSpecs(f *testing.F) {
	seeds := []struct {
		planYAML      []byte
		breakdownYAML []byte
		goalsYAML     []byte
	}{
		{
			planYAML: []byte("schema_version: 1\nchanges:\n  - name: auth-flow\n    depends_on: []\n"),
			breakdownYAML: []byte(
				"schema_version: 1\nchange: auth-flow\ndeliverables:\n  - id: d1\n    title: Add auth\n    covers: [auth]\n    acceptance_criteria: [tests pass]\n",
			),
			goalsYAML: []byte("goals:\n  - id: g1\n    status: active\n    linked_changes: [auth-flow]\n"),
		},
		{
			planYAML:      []byte("a: 1\na: 2\n"),
			breakdownYAML: []byte("x: [1, 2, 3]\nx: [4]\n"),
			goalsYAML:     []byte("goals:\n  - id: dup\n  - id: dup\n"),
		},
		{
			planYAML:      []byte(":::invalid::: [[\n"),
			breakdownYAML: []byte("null\n"),
			goalsYAML:     []byte("- just-a-list\n"),
		},
		{
			planYAML:      []byte("a: &a [1, 2]\nb: *a\n"),
			breakdownYAML: []byte("{}\n"),
			goalsYAML:     []byte("goals:\n  - id: done-goal\n    status: done\n    changes: [auth-flow]\n"),
		},
		{
			planYAML:      []byte(""),
			breakdownYAML: []byte(""),
			goalsYAML:     []byte(""),
		},
	}
	for _, s := range seeds {
		f.Add(s.planYAML, s.breakdownYAML, s.goalsYAML)
	}

	schemaRoot := f.TempDir()
	dstSchemaDir := filepath.Join(schemaRoot, filepath.FromSlash(SchemaDir))
	if err := os.MkdirAll(dstSchemaDir, 0o750); err != nil {
		f.Fatalf("MkdirAll schemas: %v", err)
	}
	srcSchemaDir := filepath.Join("testdata", "schemas", "planning")
	entries, err := os.ReadDir(srcSchemaDir)
	if err != nil {
		f.Fatalf("ReadDir testdata schemas: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		raw, rErr := os.ReadFile(filepath.Join(srcSchemaDir, entry.Name()))
		if rErr != nil {
			f.Fatalf("ReadFile %s: %v", entry.Name(), rErr)
		}
		if wErr := os.WriteFile(filepath.Join(dstSchemaDir, entry.Name()), raw, 0o600); wErr != nil {
			f.Fatalf("WriteFile %s: %v", entry.Name(), wErr)
		}
	}
	schemas, err := LoadSchemas(schemaRoot)
	if err != nil {
		f.Fatalf("LoadSchemas: %v", err)
	}

	// Verify duplicate-key rejection once up front.
	if _, dupErr := unmarshalStrictYAML([]byte("k: 1\nk: 2\n")); dupErr == nil {
		f.Fatalf("unmarshalStrictYAML accepted duplicate root keys")
	}

	f.Fuzz(func(t *testing.T, planRaw, breakdownRaw, goalsRaw []byte) {
		if len(planRaw) > maxFuzzOpenspecBytes {
			planRaw = planRaw[:maxFuzzOpenspecBytes]
		}
		if len(breakdownRaw) > maxFuzzOpenspecBytes {
			breakdownRaw = breakdownRaw[:maxFuzzOpenspecBytes]
		}
		if len(goalsRaw) > maxFuzzOpenspecBytes {
			goalsRaw = goalsRaw[:maxFuzzOpenspecBytes]
		}

		// Pure in-memory strict YAML & Draft 2020-12 schema fuzzing (zero disk I/O in hot loop).
		_, _ = unmarshalStrictYAML(planRaw)
		_, _ = unmarshalStrictYAML(breakdownRaw)
		_, _ = unmarshalStrictYAML(goalsRaw)

		if planDoc, planErrs := parseAndCheck(schemas, "plan", planRaw, PlanFile, ""); len(planErrs) == 0 && planDoc != nil {
			var plan PlanDoc
			if decErr := decodeViaJSON(planDoc, &plan); decErr != nil {
				t.Fatalf("schema-valid plan failed decodeViaJSON: %v", decErr)
			}
			if plan.SchemaVersion > SupportedVersion("plan") {
				t.Fatalf("schema-valid plan exceeded SupportedVersion: %d > %d", plan.SchemaVersion, SupportedVersion("plan"))
			}
		}

		if bdDoc, bdErrs := parseAndCheck(schemas, "breakdown", breakdownRaw, ChangesDir+"/fuzz-chg/"+BreakdownFile, "fuzz-chg"); len(bdErrs) == 0 && bdDoc != nil {
			var bd BreakdownDoc
			if decErr := decodeViaJSON(bdDoc, &bd); decErr != nil {
				t.Fatalf("schema-valid breakdown failed decodeViaJSON: %v", decErr)
			}
			if bd.SchemaVersion > SupportedVersion("breakdown") {
				t.Fatalf("schema-valid breakdown exceeded SupportedVersion: %d > %d", bd.SchemaVersion, SupportedVersion("breakdown"))
			}
			_ = extractRawDeliverables(bdDoc)
		}
	})
}

func FuzzParseTasksMarkdown(f *testing.F) {
	seeds := []struct {
		md     string
		change string
	}{
		{"- [ ] 1.1 Implement parser\n- [x] [operator] 1.2 Deploy\n* [X] 2.0 Verify [metal]\n", "chg-1"},
		{"```markdown\n- [ ] Not a real task\n```\n- [ ] Real task [infra]\n", "chg-2"},
		{"~~~\n- [ ] Inside tilde fence\n```\n- [ ] Still inside tilde fence\n~~~\n- [x] Outside\n", "chg-3"},
		{"```inline```\n- [ ] After inline code span\n", "chg-4"},
		{"- [ ] [a] 1.2.3 [b] trailing [c]\r\n- [x]   \r\n", "chg-5"},
		{"", "empty"},
		{"    * [X] indented task", "indent"},
	}
	for _, s := range seeds {
		f.Add(s.md, s.change)
	}

	f.Fuzz(func(t *testing.T, md, change string) {
		if len(md) > maxFuzzOpenspecBytes {
			md = md[:maxFuzzOpenspecBytes]
		}
		if len(change) > 256 {
			change = change[:256]
		}

		items := ParseTasks(md, change)
		for _, item := range items {
			if item.Line < 1 {
				t.Fatalf("ParseTasks returned invalid line number %d", item.Line)
			}
			if item.ID == "" {
				t.Fatalf("ParseTasks returned empty task ID at line %d", item.Line)
			}
			if item.Kind == "" {
				t.Fatalf("ParseTasks returned empty task Kind at line %d", item.Line)
			}
		}

		counts := CountTasks(items)
		var sumTotal, sumDone int
		for kind, pair := range counts.ByKind {
			if pair.Done < 0 || pair.Total < 0 || pair.Done > pair.Total {
				t.Fatalf("CountTasks invalid pair for kind %q: %+v", kind, pair)
			}
			sumTotal += pair.Total
			sumDone += pair.Done
		}
		if sumTotal != len(items) {
			t.Fatalf("CountTasks total=%d != len(items)=%d", sumTotal, len(items))
		}
		if sumDone > sumTotal {
			t.Fatalf("CountTasks done=%d > total=%d", sumDone, sumTotal)
		}
	})
}

func FuzzParseRequirements(f *testing.F) {
	seeds := []struct {
		md         string
		changeSeg  string
		capability string
	}{
		{
			md:         "## ADDED Requirements\n\n### Requirement: Auth\nMust authenticate.\n\n#### Scenario: Valid token\n- **GIVEN** a valid token\n- **WHEN** calling API\n- **THEN** return 200\n- **AND** log audit\n",
			changeSeg:  "auth-v1",
			capability: "control-plane/auth",
		},
		{
			md:         "## RENAMED Requirements\n- FROM: `### Requirement: Old Name`\n- TO: `### Requirement: New Name`\n## REMOVED Requirements\n### Requirement: Legacy\n",
			changeSeg:  "../escape",
			capability: "a/../../etc/passwd",
		},
		{
			md:         "## Requirements\n### Requirement: Main Spec\n```go\n### Requirement: Fake Inside Fence\n```\n#### Scenario: With code\n- **GIVEN** input\n```\ncode block\n```\n",
			changeSeg:  "a\\b",
			capability: "/abs/cap",
		},
		{
			md:         "## MODIFIED Requirements\n### Requirement: Edge\n~~~\n## ADDED Requirements\n~~~\n",
			changeSeg:  "bad\x00name",
			capability: "cap/",
		},
		{
			md:         "",
			changeSeg:  ".",
			capability: "..",
		},
	}
	for _, s := range seeds {
		f.Add(s.md, s.changeSeg, s.capability)
	}

	f.Fuzz(func(t *testing.T, md, changeSeg, capability string) {
		if len(md) > maxFuzzOpenspecBytes {
			md = md[:maxFuzzOpenspecBytes]
		}
		if len(changeSeg) > 512 {
			changeSeg = changeSeg[:512]
		}
		if len(capability) > 512 {
			capability = capability[:512]
		}

		headers := parseDeltaHeaders(md)
		for _, h := range headers {
			switch h.operation {
			case "ADDED", "MODIFIED", "REMOVED", "RENAMED":
			default:
				t.Fatalf("parseDeltaHeaders produced unknown operation %q", h.operation)
			}
		}

		deltaReqs := ParseDeltaDetails(md)
		for _, r := range deltaReqs {
			if r.Name == "" {
				t.Fatalf("ParseDeltaDetails emitted requirement with empty name")
			}
		}

		mainReqs := ParseMainDetails(md)
		for _, r := range mainReqs {
			if r.Operation != nil {
				t.Fatalf("ParseMainDetails emitted non-nil operation %q", *r.Operation)
			}
		}

		// Path confinement invariants for change segments and capability paths.
		if err := validateChangeSegment(changeSeg); err == nil {
			if changeSeg == "" || changeSeg == "." || changeSeg == ".." || strings.ContainsAny(changeSeg, `/\`+"\x00") {
				t.Fatalf("validateChangeSegment accepted unsafe segment %q", changeSeg)
			}
		}
		if rel, err := validateCapabilityRelPath(capability); err == nil {
			if !strings.HasPrefix(rel, "openspec/specs/") || !strings.HasSuffix(rel, "/spec.md") ||
				strings.ContainsAny(rel, `\`+"\x00") {
				t.Fatalf("validateCapabilityRelPath(%q) produced unsafe path %q", capability, rel)
			}
			for seg := range strings.SplitSeq(rel, "/") {
				if seg == "" || seg == "." || seg == ".." {
					t.Fatalf("validateCapabilityRelPath(%q) retained traversal/empty segment %q in %q", capability, seg, rel)
				}
			}
		}
	})
}
