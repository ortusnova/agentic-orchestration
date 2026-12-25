package workclass

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestLoadOverlayEmptyPathUnchanged(t *testing.T) {
	for _, p := range []string{"", "   ", "\t"} {
		cat, err := LoadOverlay(p)
		if err != nil {
			t.Fatalf("LoadOverlay(%q) error = %v, want nil", p, err)
		}
		if cat != nil {
			t.Fatalf("LoadOverlay(%q) catalog = %+v, want nil", p, cat)
		}
	}
}

func TestParseOverlayValidMergeAndCustomWorkClass(t *testing.T) {
	raw := []byte(`{
		"version": "v1",
		"node": "edge-node-01",
		"planning_store": {
			"repo": "example-org/example-specs",
			"branch": "main",
			"specs_path": "specs/openspec",
			"allowed_signers_file": "/etc/control-plane/allowed-signers"
		},
		"protected_paths": [
			"deploy/prod/**"
		],
		"workclasses": {
			"autonomous-feature": {
				"scope": {
					"repos": ["example-org/app-service", "example-org/shared-lib"],
					"add_protected_paths": ["db/migrations/**"]
				},
				"gates": {
					"ship": "auto_merge_main"
				},
				"verification_bar": {
					"require_adversarial_review": true,
					"adversarial_review_alias": "strict-reviewer",
					"require_live_proof": true,
					"require_dev_vm_proof": true,
					"max_rework_attempts": 2,
					"required_checks": ["unit-tests", "security-scan"]
				},
				"budget": {
					"max_usd": 20.5,
					"max_wall_clock": "45m",
					"concurrency": 4
				},
				"escalation": {
					"on_policy_denial": "fallback_workclass",
					"target_workclass": "arch-boundary",
					"channel": "eng-triage"
				}
			},
			"docs-curator": {
				"description": "Custom operator WorkClass for documentation updates.",
				"deliverable_adapter": "content",
				"triggers": ["manual", "schedule"],
				"lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
				"gates": {
					"pre_execute": "auto",
					"ship": "pr_review"
				},
				"verification_bar": {
					"require_lint": true
				},
				"scope": {
					"repos": ["example-org/docs"]
				},
				"budget": {
					"max_usd": 4.0,
					"max_wall_clock": "20m",
					"max_retries": 2,
					"max_open_prs": 2,
					"max_spawn_depth": 1,
					"concurrency": 2
				},
				"escalation": {
					"on_failure": "notify",
					"on_budget_exceed": "halt",
					"on_policy_denial": "human_review"
				}
			}
		}
	}`)

	cat, err := ParseOverlay(raw)
	if err != nil {
		t.Fatalf("ParseOverlay failed: %v", err)
	}
	if cat.Node() != "edge-node-01" {
		t.Fatalf("Node() = %q, want edge-node-01", cat.Node())
	}
	ps := cat.PlanningStore()
	if ps == nil {
		t.Fatal("PlanningStore() = nil, want configured")
	}
	if ps.Repo != "example-org/example-specs" || ps.Branch != "main" || ps.SpecsPath != "specs/openspec" || !ps.RequireSignedCommits {
		t.Fatalf("PlanningStore() = %+v", ps)
	}

	// All embedded presets + 1 custom operator WorkClass.
	wantCount := len(BuiltinPresetIDs()) + 1
	if got := len(cat.IDs()); got != wantCount {
		t.Fatalf("len(IDs()) = %d, want %d (%v)", got, wantCount, cat.IDs())
	}

	// Check tuned autonomous-feature fields and preserved defaults.
	af, ok := cat.Get(PresetAutonomousFeature)
	if !ok {
		t.Fatal("missing autonomous-feature")
	}
	if af.Gates.PreExecute != GateSignedApproval || af.Gates.Ship != GateAutoMergeMain {
		t.Fatalf("autonomous-feature gates = %+v, want pre_execute=signed_approval ship=auto_merge_main", af.Gates)
	}
	if !af.RequiresAdversarialReview() || !af.RequiresDevVMProof() || af.AdversarialReviewModelAlias() != "strict-reviewer" {
		t.Fatalf("autonomous-feature review/proof helpers failed: %+v", af.VerificationBar)
	}
	if af.VerificationBar.MaxReworkAttempts != 2 {
		t.Fatalf("MaxReworkAttempts = %d, want 2", af.VerificationBar.MaxReworkAttempts)
	}
	if af.Budget.MaxUSD != 20.5 || af.Budget.MaxWallClock.Duration() != 45*time.Minute || af.Budget.Concurrency != 4 {
		t.Fatalf("autonomous-feature budget = %+v", af.Budget)
	}
	if af.Budget.MaxRetries != 3 || af.Budget.MaxOpenPRs != 5 || af.Budget.MaxSpawnDepth != 2 {
		t.Fatalf("autonomous-feature unpatched budget fields changed: %+v", af.Budget)
	}
	if !af.VerificationBar.RequireTests || !af.VerificationBar.RequireLiveProof || !slices.Equal(af.VerificationBar.RequiredChecks, []string{"unit-tests", "security-scan"}) {
		t.Fatalf("autonomous-feature verification_bar = %+v", af.VerificationBar)
	}
	if !slices.Equal(af.Scope.Repos, []string{"example-org/app-service", "example-org/shared-lib"}) {
		t.Fatalf("autonomous-feature scope.repos = %v", af.Scope.Repos)
	}
	for _, wantPath := range append(MandatoryProtectedPaths(), "db/migrations/**", "deploy/prod/**") {
		if !slices.Contains(af.Scope.ProtectedPaths, wantPath) {
			t.Errorf("autonomous-feature missing protected_paths entry %q", wantPath)
		}
	}

	// Check AllProtectedPaths includes global, per-workclass, and mandatory patterns.
	allProtected := cat.AllProtectedPaths()
	for _, wantPath := range []string{"db/migrations/**", "deploy/prod/**", ".github/CODEOWNERS", ".github/workflows/**", "**/secrets/**", "**/sops/**", "**/*.age", "**/.env*"} {
		if !slices.Contains(allProtected, wantPath) {
			t.Errorf("AllProtectedPaths missing %q", wantPath)
		}
	}

	// Check custom operator WorkClass inherited mandatory protected paths + global protected paths.
	dc, ok := cat.Get("docs-curator")
	if !ok {
		t.Fatal("missing custom workclass docs-curator")
	}
	if dc.DeliverableAdapter != AdapterContent {
		t.Fatalf("docs-curator adapter = %q, want content", dc.DeliverableAdapter)
	}
	for _, wantPath := range append(MandatoryProtectedPaths(), "deploy/prod/**") {
		if !slices.Contains(dc.Scope.ProtectedPaths, wantPath) {
			t.Errorf("docs-curator missing protected_paths entry %q", wantPath)
		}
	}

	// Check untouched preset also received global protected_paths.
	triage, ok := cat.Get(PresetOpsTriage)
	if !ok {
		t.Fatal("missing ops-triage")
	}
	if !slices.Contains(triage.Scope.ProtectedPaths, "deploy/prod/**") {
		t.Errorf("ops-triage missing global protected_paths entry deploy/prod/**")
	}
}

func TestParseOverlayProtectedPathsUnionSemantics(t *testing.T) {
	// Overlays setting scope.protected_paths directly do not need to repeat
	// mandatoryProtectedPaths verbatim; the loader automatically unions
	// MandatoryProtectedPaths() fail-closed so boundaries can never be dropped.
	raw := []byte(`{
		"workclasses": {
			"autonomous-feature": {
				"scope": {
					"protected_paths": ["custom/locked/**"]
				}
			},
			"ops-repair": {
				"scope": {
					"protected_paths": []
				}
			}
		}
	}`)
	cat, err := ParseOverlay(raw)
	if err != nil {
		t.Fatalf("ParseOverlay union overlay failed: %v", err)
	}
	ev := NewPolicyEvaluator(cat)

	for _, id := range []string{PresetAutonomousFeature, PresetOpsRepair} {
		for _, p := range []string{
			".github/CODEOWNERS",
			".github/workflows/ci.yml",
			".github/scripts/gate.py",
			".env.production",
			"secrets/db.yaml",
			"deploy/sops/prod.yaml",
			"config/secret.age",
			"k8s/dev/NetworkPolicy.yaml",
			"BOUNDARIES.md",
			"flux/prod/kustomization.yaml",
		} {
			d := ev.CheckPaths(PathCheckRequest{
				WorkClassID: id,
				Entries:     []DiffEntry{{Operation: DiffModify, Path: p}},
			})
			if d.Allowed || d.Reason != ReasonProtectedPath {
				t.Errorf("workclass %q path %q: got %+v, want denied/%s", id, p, d, ReasonProtectedPath)
			}
		}
	}

	// And the custom pattern added on autonomous-feature is also enforced.
	dCustom := ev.CheckPaths(PathCheckRequest{
		WorkClassID: PresetAutonomousFeature,
		Entries:     []DiffEntry{{Operation: DiffModify, Path: "custom/locked/secret.txt"}},
	})
	if dCustom.Allowed || dCustom.Reason != ReasonProtectedPath {
		t.Fatalf("custom/locked/secret.txt = %+v, want denied/%s", dCustom, ReasonProtectedPath)
	}
}

func TestLoadOverlayFromFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "workclass-overlay.json")
	content := `{"version":"v1","node":"test-node","workclasses":{"ops-triage":{"budget":{"concurrency":6}}}}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	cat, err := LoadOverlay(path)
	if err != nil {
		t.Fatalf("LoadOverlay(%s) failed: %v", path, err)
	}
	wc, ok := cat.Get(PresetOpsTriage)
	if !ok || wc.Budget.Concurrency != 6 {
		t.Fatalf("ops-triage concurrency = %d, want 6", wc.Budget.Concurrency)
	}

	if _, err := LoadOverlay(filepath.Join(dir, "does-not-exist.json")); err == nil {
		t.Fatal("LoadOverlay on missing file succeeded, want error")
	}
}

func TestParseOverlayInvalidFailsClosed(t *testing.T) {
	cases := []struct {
		name    string
		json    string
		wantErr string
	}{
		{
			name:    "unknown_pre_execute_gate",
			json:    `{"workclasses":{"ops-triage":{"gates":{"pre_execute":"yolo"}}}}`,
			wantErr: "unknown pre_execute gate",
		},
		{
			name:    "ship_only_gate_in_pre_execute",
			json:    `{"workclasses":{"ops-triage":{"gates":{"pre_execute":"auto_merge"}}}}`,
			wantErr: "unknown pre_execute gate",
		},
		{
			name:    "ship_only_auto_merge_main_in_pre_execute",
			json:    `{"workclasses":{"ops-triage":{"gates":{"pre_execute":"auto_merge_main"}}}}`,
			wantErr: "unknown pre_execute gate",
		},
		{
			name:    "unknown_ship_gate",
			json:    `{"workclasses":{"ops-triage":{"gates":{"ship":"force_push"}}}}`,
			wantErr: "unknown ship gate",
		},
		{
			name:    "pre_execute_only_gate_in_ship",
			json:    `{"workclasses":{"ops-triage":{"gates":{"ship":"auto"}}}}`,
			wantErr: "unknown ship gate",
		},
		{
			name:    "unknown_adapter",
			json:    `{"workclasses":{"ops-triage":{"deliverable_adapter":"magic-deploy"}}}`,
			wantErr: "unknown deliverable_adapter",
		},
		{
			name:    "unknown_trigger",
			json:    `{"workclasses":{"ops-triage":{"triggers":["telepathy"]}}}`,
			wantErr: "unknown trigger",
		},
		{
			name:    "empty_triggers",
			json:    `{"workclasses":{"ops-triage":{"triggers":[]}}}`,
			wantErr: "triggers must not be empty",
		},
		{
			name:    "duplicate_triggers",
			json:    `{"workclasses":{"ops-triage":{"triggers":["manual","manual"]}}}`,
			wantErr: "duplicate trigger",
		},
		{
			name:    "unknown_lifecycle_stage",
			json:    `{"workclasses":{"ops-triage":{"lifecycle":["prepare_workspace","teleport"]}}}`,
			wantErr: "unknown lifecycle stage",
		},
		{
			name:    "empty_lifecycle",
			json:    `{"workclasses":{"ops-triage":{"lifecycle":[]}}}`,
			wantErr: "lifecycle must not be empty",
		},
		{
			name:    "invalid_glob_traversal",
			json:    `{"protected_paths":["../secrets/**"]}`,
			wantErr: "must not contain \"..\"",
		},
		{
			name:    "invalid_glob_absolute",
			json:    `{"protected_paths":["/etc/passwd"]}`,
			wantErr: "must be relative",
		},
		{
			name:    "invalid_glob_partial_doublestar",
			json:    `{"workclasses":{"ops-triage":{"scope":{"add_protected_paths":["foo**bar/baz"]}}}}`,
			wantErr: "standalone path segment",
		},
		{
			name:    "invalid_glob_unclosed_bracket",
			json:    `{"workclasses":{"ops-triage":{"scope":{"add_protected_paths":["config/[unclosed.json"]}}}}`,
			wantErr: "invalid glob segment",
		},
		{
			name:    "invalid_glob_backslash",
			json:    `{"protected_paths":["deploy\\prod\\**"]}`,
			wantErr: "must use '/' separators",
		},
		{
			name:    "invalid_scope_protected_paths_backslash",
			json:    `{"workclasses":{"ops-triage":{"scope":{"protected_paths":["deploy\\prod\\**"]}}}}`,
			wantErr: "must use '/' separators",
		},
		{
			name:    "negative_max_rework_attempts",
			json:    `{"workclasses":{"autonomous-feature":{"verification_bar":{"max_rework_attempts":-1}}}}`,
			wantErr: "max_rework_attempts must be >= 0",
		},
		{
			name:    "invalid_adversarial_review_alias",
			json:    `{"workclasses":{"autonomous-feature":{"verification_bar":{"adversarial_review_alias":" bad "}}}}`,
			wantErr: "invalid verification_bar.adversarial_review_alias",
		},
		{
			name:    "zero_max_usd",
			json:    `{"workclasses":{"ops-triage":{"budget":{"max_usd":0}}}}`,
			wantErr: "budget.max_usd must be finite and > 0",
		},
		{
			name:    "negative_max_usd",
			json:    `{"workclasses":{"ops-triage":{"budget":{"max_usd":-1.5}}}}`,
			wantErr: "budget.max_usd must be finite and > 0",
		},
		{
			name:    "zero_max_wall_clock",
			json:    `{"workclasses":{"ops-triage":{"budget":{"max_wall_clock":"0s"}}}}`,
			wantErr: "budget.max_wall_clock must be > 0",
		},
		{
			name:    "negative_max_wall_clock",
			json:    `{"workclasses":{"ops-triage":{"budget":{"max_wall_clock":"-5m"}}}}`,
			wantErr: "budget.max_wall_clock must be > 0",
		},
		{
			name:    "zero_max_retries",
			json:    `{"workclasses":{"ops-triage":{"budget":{"max_retries":0}}}}`,
			wantErr: "budget.max_retries must be > 0",
		},
		{
			name:    "negative_max_open_prs",
			json:    `{"workclasses":{"ops-triage":{"budget":{"max_open_prs":-1}}}}`,
			wantErr: "budget.max_open_prs must be > 0",
		},
		{
			name:    "zero_max_spawn_depth",
			json:    `{"workclasses":{"ops-triage":{"budget":{"max_spawn_depth":0}}}}`,
			wantErr: "budget.max_spawn_depth must be > 0",
		},
		{
			name:    "zero_concurrency",
			json:    `{"workclasses":{"ops-triage":{"budget":{"concurrency":0}}}}`,
			wantErr: "budget.concurrency must be > 0",
		},
		{
			name:    "remove_mandatory_protected_path_explicitly",
			json:    `{"workclasses":{"autonomous-feature":{"scope":{"remove_protected_paths":["**/workclass*.json"]}}}}`,
			wantErr: "hard invariant violation: cannot remove mandatory protected_paths",
		},
		{
			name:    "remove_mandatory_protected_path_case_insensitive",
			json:    `{"workclasses":{"autonomous-feature":{"scope":{"remove_protected_paths":[".GITHUB/CODEOWNERS"]}}}}`,
			wantErr: "hard invariant violation: cannot remove mandatory protected_paths",
		},
		{
			name:    "weaken_arch_boundary_pre_execute_gate",
			json:    `{"workclasses":{"arch-boundary":{"gates":{"pre_execute":"auto"}}}}`,
			wantErr: "hard invariant violation: pre_execute gate",
		},
		{
			name:    "weaken_arch_boundary_ship_gate",
			json:    `{"workclasses":{"arch-boundary":{"gates":{"ship":"auto_merge"}}}}`,
			wantErr: "hard invariant violation: ship gate",
		},
		{
			name:    "weaken_arch_boundary_ship_gate_auto_merge_main",
			json:    `{"workclasses":{"arch-boundary":{"gates":{"ship":"auto_merge_main"}}}}`,
			wantErr: "hard invariant violation: ship gate",
		},
		{
			name:    "unknown_escalation_action",
			json:    `{"workclasses":{"ops-triage":{"escalation":{"on_failure":"ignore"}}}}`,
			wantErr: "unknown escalation.on_failure",
		},
		{
			name:    "fallback_workclass_missing_target",
			json:    `{"workclasses":{"ops-triage":{"escalation":{"on_policy_denial":"fallback_workclass"}}}}`,
			wantErr: "requires escalation.target_workclass",
		},
		{
			name:    "fallback_workclass_nonexistent_target",
			json:    `{"workclasses":{"ops-triage":{"escalation":{"on_policy_denial":"fallback_workclass","target_workclass":"no-such-class"}}}}`,
			wantErr: "does not exist in catalog",
		},
		{
			name:    "unknown_json_field",
			json:    `{"bogus_key":true}`,
			wantErr: "decode JSON",
		},
		{
			name:    "duplicate_json_key",
			json:    `{"node":"a","node":"b"}`,
			wantErr: "duplicate key",
		},
		{
			name:    "duplicate_nested_workclass_key",
			json:    `{"workclasses":{"ops-triage":{"budget":{"concurrency":1}},"ops-triage":{"budget":{"concurrency":2}}}}`,
			wantErr: "duplicate key",
		},
		{
			name:    "case_folded_duplicate_json_key",
			json:    `{"workclasses":{"autonomous-feature":{"gates":{"ship":"pr_review","SHIP":"auto_merge"}}}}`,
			wantErr: "duplicate key",
		},
		{
			name:    "null_root_json_rejected",
			json:    `null`,
			wantErr: "root JSON value must be an object",
		},
		{
			name:    "null_workclass_entry_rejected",
			json:    `{"workclasses":{"ops-triage":null}}`,
			wantErr: "must be a JSON object, not null",
		},
		{
			name:    "trailing_json_data",
			json:    `{"version":"v1"}{"extra":true}`,
			wantErr: "trailing data",
		},
		{
			name:    "unsupported_version",
			json:    `{"version":"v99"}`,
			wantErr: "unsupported version",
		},
		{
			name:    "mismatched_workclass_id",
			json:    `{"workclasses":{"ops-triage":{"id":"other-id"}}}`,
			wantErr: "mismatched id",
		},
		{
			name:    "planning_store_wildcard_repo",
			json:    `{"planning_store":{"repo":"*"}}`,
			wantErr: "planning_store.repo must name a concrete repository",
		},
		{
			name:    "planning_store_specs_path_traversal",
			json:    `{"planning_store":{"repo":"example/specs","specs_path":"../outside"}}`,
			wantErr: "path traversal",
		},
		{
			name:    "custom_workclass_missing_required_budget",
			json:    `{"workclasses":{"custom-one":{"deliverable_adapter":"ops","triggers":["manual"],"lifecycle":["prepare_workspace"],"gates":{"pre_execute":"auto","ship":"report_only"},"escalation":{"on_failure":"halt","on_budget_exceed":"halt","on_policy_denial":"halt"}}}}`,
			wantErr: "budget.max_usd must be finite and > 0",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseOverlay([]byte(tc.json))
			if err == nil {
				t.Fatalf("ParseOverlay succeeded, want error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestParseOverlayRemoveNonMandatoryProtectedPathAllowed(t *testing.T) {
	// Verify remove_protected_paths works for non-mandatory paths (e.g., if a
	// custom pattern was present) while preserving all mandatory paths.
	raw := []byte(`{
		"workclasses": {
			"arch-boundary": {
				"gates": {
					"pre_execute": "deny",
					"ship": "deny"
				},
				"scope": {
					"add_protected_paths": ["custom/sensitive/**"],
					"remove_protected_paths": ["custom/nonexistent/**"]
				}
			}
		}
	}`)
	cat, err := ParseOverlay(raw)
	if err != nil {
		t.Fatalf("ParseOverlay failed: %v", err)
	}
	ab, _ := cat.Get(PresetArchBoundary)
	if ab.Gates.PreExecute != GateDeny || ab.Gates.Ship != GateDeny {
		t.Fatalf("arch-boundary deny override failed: %+v", ab.Gates)
	}
}
