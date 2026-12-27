package workclass

import (
	"io/fs"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestMergeOverlayTenantLayeringPreservesBaseAndFailsClosed(t *testing.T) {
	baseJSON := `{
		"version": "v1",
		"node": "region-west",
		"planning_store": {"repo": "acme/specs", "branch": "main", "specs_path": "openspec"},
		"protected_paths": ["estate/core/**"],
		"workclasses": {
			"autonomous-feature": {
				"budget": {
					"max_usd": 10.0,
					"max_wall_clock": "1h",
					"max_retries": 2,
					"max_open_prs": 3,
					"max_spawn_depth": 2,
					"concurrency": 2
				},
				"scope": {
					"add_protected_paths": ["estate/feature-locked/**"]
				}
			},
			"operator-custom": {
				"description": "Operator-defined base workclass",
				"deliverable_adapter": "engineering",
				"triggers": ["manual"],
				"lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
				"gates": {"pre_execute": "auto", "ship": "pr_review"},
				"verification_bar": {"require_tests": true},
				"scope": {"repos": ["acme/app"]},
				"budget": {
					"max_usd": 8.0,
					"max_wall_clock": "30m",
					"max_retries": 1,
					"max_open_prs": 1,
					"max_spawn_depth": 1,
					"concurrency": 1
				},
				"escalation": {"on_failure": "human_review", "on_budget_exceed": "halt", "on_policy_denial": "halt"}
			}
		}
	}`
	baseCat, err := ParseOverlay([]byte(baseJSON))
	if err != nil {
		t.Fatalf("ParseOverlay(base): %v", err)
	}

	t.Run("tightening_and_custom_tenant_workclass_allowed", func(t *testing.T) {
		tenantJSON := `{
			"version": "v1",
			"protected_paths": ["tenant/global-locked/**"],
			"workclasses": {
				"autonomous-feature": {
					"budget": {"max_usd": 4.5, "max_wall_clock": "30m", "concurrency": 1},
					"scope": {
						"protected_paths": ["tenant/explicit/**"],
						"add_protected_paths": ["tenant/extra/**"]
					}
				},
				"tenant-custom": {
					"description": "Tenant custom class",
					"deliverable_adapter": "engineering",
					"triggers": ["manual"],
					"lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
					"gates": {"pre_execute": "auto", "ship": "pr_review"},
					"verification_bar": {"require_tests": true},
					"scope": {"repos": ["acme/service"]},
					"budget": {
						"max_usd": 5.0,
						"max_wall_clock": "20m",
						"max_retries": 1,
						"max_open_prs": 1,
						"max_spawn_depth": 1,
						"concurrency": 1
					},
					"escalation": {"on_failure": "human_review", "on_budget_exceed": "halt", "on_policy_denial": "halt"}
				}
			}
		}`
		merged, err := MergeOverlay(baseCat, []byte(tenantJSON))
		if err != nil {
			t.Fatalf("MergeOverlay valid tenant overlay failed: %v", err)
		}
		if merged.Node() != "region-west" {
			t.Fatalf("Node() = %q, want region-west", merged.Node())
		}
		if ps := merged.PlanningStore(); ps == nil || ps.Repo != "acme/specs" || ps.SpecsPath != "openspec" {
			t.Fatalf("PlanningStore() = %+v, want acme/specs", ps)
		}
		if _, ok := merged.Get("operator-custom"); !ok {
			t.Fatal("operator-custom workclass was not preserved")
		}
		af, ok := merged.Get(PresetAutonomousFeature)
		if !ok {
			t.Fatal("missing autonomous-feature")
		}
		if af.Budget.MaxUSD != 4.5 || af.Budget.MaxWallClock.Duration() != 30*time.Minute || af.Budget.Concurrency != 1 {
			t.Fatalf("unexpected tightened budget: %+v", af.Budget)
		}
		for _, want := range []string{
			"estate/core/**",
			"estate/feature-locked/**",
			"tenant/global-locked/**",
			"tenant/explicit/**",
			"tenant/extra/**",
			".github/CODEOWNERS",
		} {
			if !slices.Contains(af.Scope.ProtectedPaths, want) {
				t.Errorf("autonomous-feature missing protected path %q", want)
			}
		}
		tc, ok := merged.Get("tenant-custom")
		if !ok {
			t.Fatal("missing tenant-custom")
		}
		for _, want := range []string{"estate/core/**", "tenant/global-locked/**", ".github/CODEOWNERS"} {
			if !slices.Contains(tc.Scope.ProtectedPaths, want) {
				t.Errorf("tenant-custom missing inherited protected path %q", want)
			}
		}
	})

	t.Run("nil_base_layers_onto_embedded_presets", func(t *testing.T) {
		merged, err := MergeOverlay(nil, []byte(`{"workclasses":{"ops-triage":{"budget":{"max_usd":2.0}}}}`))
		if err != nil {
			t.Fatalf("MergeOverlay(nil): %v", err)
		}
		ot, ok := merged.Get(PresetOpsTriage)
		if !ok || ot.Budget.MaxUSD != 2.0 {
			t.Fatalf("ops-triage = %+v, want max_usd=2.0", ot)
		}
	})

	t.Run("weakening_budgets_paths_arch_boundary_or_base_metadata_fails_closed", func(t *testing.T) {
		cases := []struct {
			name    string
			json    string
			wantErr string
		}{
			{
				name:    "raise_max_usd",
				json:    `{"workclasses":{"autonomous-feature":{"budget":{"max_usd":12.0}}}}`,
				wantErr: "budget.max_usd 12 exceeds base ceiling 10",
			},
			{
				name:    "raise_max_wall_clock",
				json:    `{"workclasses":{"autonomous-feature":{"budget":{"max_wall_clock":"2h"}}}}`,
				wantErr: "budget.max_wall_clock 2h0m0s exceeds base ceiling 1h0m0s",
			},
			{
				name:    "raise_max_retries",
				json:    `{"workclasses":{"autonomous-feature":{"budget":{"max_retries":3}}}}`,
				wantErr: "budget.max_retries 3 exceeds base ceiling 2",
			},
			{
				name:    "raise_max_open_prs",
				json:    `{"workclasses":{"autonomous-feature":{"budget":{"max_open_prs":4}}}}`,
				wantErr: "budget.max_open_prs 4 exceeds base ceiling 3",
			},
			{
				name:    "raise_max_spawn_depth",
				json:    `{"workclasses":{"autonomous-feature":{"budget":{"max_spawn_depth":3}}}}`,
				wantErr: "budget.max_spawn_depth 3 exceeds base ceiling 2",
			},
			{
				name:    "raise_concurrency",
				json:    `{"workclasses":{"autonomous-feature":{"budget":{"concurrency":3}}}}`,
				wantErr: "budget.concurrency 3 exceeds base ceiling 2",
			},
			{
				name:    "remove_base_global_protected_path",
				json:    `{"workclasses":{"autonomous-feature":{"scope":{"remove_protected_paths":["estate/core/**"]}}}}`,
				wantErr: "cannot weaken base or mandatory protected_paths",
			},
			{
				name:    "remove_base_subpath_under_glob",
				json:    `{"workclasses":{"autonomous-feature":{"scope":{"remove_protected_paths":["estate/core/sub/file.yaml"]}}}}`,
				wantErr: "cannot weaken base or mandatory protected_paths",
			},
			{
				name:    "remove_base_workclass_protected_path",
				json:    `{"workclasses":{"autonomous-feature":{"scope":{"remove_protected_paths":["estate/feature-locked/**"]}}}}`,
				wantErr: "cannot weaken base or mandatory protected_paths",
			},
			{
				name:    "remove_mandatory_protected_path",
				json:    `{"workclasses":{"autonomous-feature":{"scope":{"remove_protected_paths":[".github/CODEOWNERS"]}}}}`,
				wantErr: "cannot remove mandatory protected_paths",
			},
			{
				name:    "weaken_arch_boundary_pre_execute",
				json:    `{"workclasses":{"arch-boundary":{"gates":{"pre_execute":"auto"}}}}`,
				wantErr: "gates.pre_execute \"auto\" weakens base gate \"signed_approval\"",
			},
			{
				name:    "weaken_arch_boundary_ship",
				json:    `{"workclasses":{"arch-boundary":{"gates":{"ship":"pr_review"}}}}`,
				wantErr: "gates.ship \"pr_review\" weakens base gate \"signed_approval\"",
			},
			{
				name:    "override_base_node",
				json:    `{"node":"rogue-node"}`,
				wantErr: "cannot set or override node",
			},
			{
				name:    "override_base_planning_store",
				json:    `{"planning_store":{"repo":"evil/specs"}}`,
				wantErr: "cannot set or override planning_store",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := MergeOverlay(baseCat, []byte(tc.json))
				if err == nil {
					t.Fatalf("MergeOverlay succeeded, want error containing %q", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
				}
			})
		}
	})

	t.Run("injecting_node_or_planning_store_when_base_empty_fails_closed", func(t *testing.T) {
		presets, err := LoadPresets()
		if err != nil {
			t.Fatalf("LoadPresets: %v", err)
		}
		for _, base := range []*Catalog{nil, presets} {
			if _, err := MergeOverlay(base, []byte(`{"node":"injected-node"}`)); err == nil || !strings.Contains(err.Error(), "cannot set or override node") {
				t.Fatalf("MergeOverlay(base=%v, node) = %v, want node injection rejection", base != nil, err)
			}
			if _, err := MergeOverlay(base, []byte(`{"planning_store":{"repo":"evil/specs","branch":"main"}}`)); err == nil || !strings.Contains(err.Error(), "cannot set or override planning_store") {
				t.Fatalf("MergeOverlay(base=%v, planning_store) = %v, want planning_store injection rejection", base != nil, err)
			}
		}
	})

	t.Run("monotonic_gates_verification_bar_and_scope_repos", func(t *testing.T) {
		restrictedBase, err := ParseOverlay([]byte(`{
			"version": "v1",
			"workclasses": {
				"autonomous-feature": {
					"gates": {"pre_execute": "human_approval", "ship": "pr_review"},
					"verification_bar": {
						"require_tests": true,
						"require_lint": true,
						"require_ci": true,
						"require_criteria_review": true,
						"require_adversarial_review": true,
						"require_live_proof": true,
						"require_dev_vm_proof": true,
						"required_checks": ["unit", "security-scan"]
					},
					"scope": {"repos": ["acme/app-a", "acme/app-b"]}
				},
				"ops-triage": {
					"gates": {"pre_execute": "auto", "ship": "report_only"}
				},
				"research-spike": {
					"gates": {"pre_execute": "deny", "ship": "deny"}
				}
			}
		}`))
		if err != nil {
			t.Fatalf("ParseOverlay restrictedBase: %v", err)
		}

		// Tightening gates, verification_bar, and scope.repos MUST succeed.
		tightened, err := MergeOverlay(restrictedBase, []byte(`{
			"workclasses": {
				"autonomous-feature": {
					"gates": {"pre_execute": "signed_approval", "ship": "human_approval"},
					"verification_bar": {"required_checks": ["unit", "security-scan", "extra-check"]},
					"scope": {"repos": ["acme/app-a"]}
				},
				"ops-triage": {
					"gates": {"pre_execute": "human_approval", "ship": "deny"}
				}
			}
		}`))
		if err != nil {
			t.Fatalf("MergeOverlay valid tightening failed: %v", err)
		}
		af, _ := tightened.Get(PresetAutonomousFeature)
		if af.Gates.PreExecute != GateSignedApproval || af.Gates.Ship != GateHumanApproval {
			t.Fatalf("unexpected tightened gates: %+v", af.Gates)
		}
		if !slices.Equal(af.Scope.Repos, []string{"acme/app-a"}) {
			t.Fatalf("unexpected tightened repos: %v", af.Scope.Repos)
		}

		// Weakening ANY gate, verification_bar requirement, or scope.repos MUST fail closed.
		weakenCases := []struct {
			name    string
			json    string
			wantErr string
		}{
			{
				name:    "weaken_pre_execute_human_to_auto",
				json:    `{"workclasses":{"autonomous-feature":{"gates":{"pre_execute":"auto"}}}}`,
				wantErr: "gates.pre_execute",
			},
			{
				name:    "weaken_pre_execute_deny_to_signed",
				json:    `{"workclasses":{"research-spike":{"gates":{"pre_execute":"signed_approval"}}}}`,
				wantErr: "gates.pre_execute",
			},
			{
				name:    "weaken_ship_pr_review_to_auto_merge",
				json:    `{"workclasses":{"autonomous-feature":{"gates":{"ship":"auto_merge"}}}}`,
				wantErr: "gates.ship",
			},
			{
				name:    "weaken_ship_pr_review_to_auto_merge_main",
				json:    `{"workclasses":{"autonomous-feature":{"gates":{"ship":"auto_merge_main"}}}}`,
				wantErr: "gates.ship",
			},
			{
				name:    "weaken_ship_report_only_to_signed_approval",
				json:    `{"workclasses":{"ops-triage":{"gates":{"ship":"signed_approval"}}}}`,
				wantErr: "gates.ship",
			},
			{
				name:    "weaken_ship_report_only_to_pr_review",
				json:    `{"workclasses":{"ops-triage":{"gates":{"ship":"pr_review"}}}}`,
				wantErr: "gates.ship",
			},
			{
				name:    "weaken_ship_deny_to_report_only",
				json:    `{"workclasses":{"research-spike":{"gates":{"ship":"report_only"}}}}`,
				wantErr: "gates.ship",
			},
			{
				name:    "weaken_require_tests",
				json:    `{"workclasses":{"autonomous-feature":{"verification_bar":{"require_tests":false}}}}`,
				wantErr: "verification_bar.require_tests",
			},
			{
				name:    "weaken_require_lint",
				json:    `{"workclasses":{"autonomous-feature":{"verification_bar":{"require_lint":false}}}}`,
				wantErr: "verification_bar.require_lint",
			},
			{
				name:    "weaken_require_ci",
				json:    `{"workclasses":{"autonomous-feature":{"verification_bar":{"require_ci":false}}}}`,
				wantErr: "verification_bar.require_ci",
			},
			{
				name:    "weaken_require_criteria_review",
				json:    `{"workclasses":{"autonomous-feature":{"verification_bar":{"require_criteria_review":false}}}}`,
				wantErr: "verification_bar.require_criteria_review",
			},
			{
				name:    "weaken_require_adversarial_review",
				json:    `{"workclasses":{"autonomous-feature":{"verification_bar":{"require_adversarial_review":false}}}}`,
				wantErr: "verification_bar.require_adversarial_review",
			},
			{
				name:    "weaken_require_live_proof",
				json:    `{"workclasses":{"autonomous-feature":{"verification_bar":{"require_live_proof":false}}}}`,
				wantErr: "verification_bar.require_live_proof",
			},
			{
				name:    "weaken_require_dev_vm_proof",
				json:    `{"workclasses":{"autonomous-feature":{"verification_bar":{"require_dev_vm_proof":false}}}}`,
				wantErr: "verification_bar.require_dev_vm_proof",
			},
			{
				name:    "drop_base_required_check",
				json:    `{"workclasses":{"autonomous-feature":{"verification_bar":{"required_checks":["unit"]}}}}`,
				wantErr: "cannot remove base required check \"security-scan\"",
			},
			{
				name:    "widen_scope_repos_to_empty",
				json:    `{"workclasses":{"autonomous-feature":{"scope":{"repos":[]}}}}`,
				wantErr: "scope.repos cannot be emptied",
			},
			{
				name:    "widen_scope_repos_to_wildcard",
				json:    `{"workclasses":{"autonomous-feature":{"scope":{"repos":["*"]}}}}`,
				wantErr: "cannot use wildcard",
			},
			{
				name:    "add_disallowed_repo_outside_base",
				json:    `{"workclasses":{"autonomous-feature":{"scope":{"repos":["acme/app-a","evil/other"]}}}}`,
				wantErr: "outside base scope.repos",
			},
		}
		for _, tc := range weakenCases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := MergeOverlay(restrictedBase, []byte(tc.json))
				if err == nil {
					t.Fatalf("MergeOverlay succeeded, want error containing %q", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
				}
			})
		}
	})
}

func TestLifecycleOrderingValidationAndCheckLifecycle(t *testing.T) {
	t.Run("out_of_order_lifecycle_rejected_fail_closed", func(t *testing.T) {
		badOrders := [][]LifecycleStage{
			{StageShipDeliverable, StagePrepareWorkspace},
			{StagePrepareWorkspace, StageVerifyGate, StageExecuteSession, StageShipDeliverable},
			{StageExecuteSession, StagePrepareWorkspace},
			{StageVerifyGate, StageExecuteSession},
		}
		for _, order := range badOrders {
			wc := WorkClass{
				ID:                 "bad-order",
				DeliverableAdapter: AdapterEngineering,
				Triggers:           []Trigger{TriggerManual},
				Lifecycle:          order,
				Gates:              Gates{PreExecute: GateAuto, Ship: GatePRReview},
				Budget: Budget{
					MaxUSD:        5.0,
					MaxWallClock:  Duration(30 * time.Minute),
					MaxRetries:    1,
					MaxOpenPRs:    1,
					MaxSpawnDepth: 1,
					Concurrency:   1,
				},
				Escalation: Escalation{
					OnFailure:      EscalationHalt,
					OnBudgetExceed: EscalationHalt,
					OnPolicyDenial: EscalationHalt,
				},
			}
			if err := wc.Validate(); err == nil || !strings.Contains(err.Error(), "out of order") {
				t.Errorf("Validate(%v) = %v, want out-of-order error", order, err)
			}
			if err := wc.ValidatePolicy(); err == nil || !strings.Contains(err.Error(), "out of order") {
				t.Errorf("ValidatePolicy(%v) = %v, want out-of-order error", order, err)
			}
		}

		// Overlay with inverted lifecycle must fail closed.
		_, err := ParseOverlay([]byte(`{"workclasses":{"ops-triage":{"lifecycle":["ship_deliverable","prepare_workspace"]}}}`))
		if err == nil || !strings.Contains(err.Error(), "out of order") {
			t.Fatalf("ParseOverlay inverted lifecycle = %v, want out-of-order error", err)
		}
	})

	t.Run("check_lifecycle_transitions", func(t *testing.T) {
		cat, err := ParseOverlay([]byte(`{
			"workclasses": {
				"short-flow": {
					"description": "Subset monotonic lifecycle",
					"deliverable_adapter": "research",
					"triggers": ["manual"],
					"lifecycle": ["prepare_workspace", "execute_session", "ship_deliverable"],
					"gates": {"pre_execute": "auto", "ship": "report_only"},
					"budget": {
						"max_usd": 3.0,
						"max_wall_clock": "15m",
						"max_retries": 1,
						"max_open_prs": 1,
						"max_spawn_depth": 1,
						"concurrency": 1
					},
					"escalation": {"on_failure": "notify", "on_budget_exceed": "notify", "on_policy_denial": "notify"}
				}
			}
		}`))
		if err != nil {
			t.Fatalf("ParseOverlay: %v", err)
		}
		ev := NewPolicyEvaluator(cat)

		// Valid progression through full 4-stage lifecycle.
		valid := [][2]LifecycleStage{
			{"", StagePrepareWorkspace},
			{StagePrepareWorkspace, StageExecuteSession},
			{StageExecuteSession, StageVerifyGate},
			{StageVerifyGate, StageShipDeliverable},
		}
		for _, step := range valid {
			d := ev.CheckLifecycle(PresetAutonomousFeature, step[0], step[1])
			if !d.Allowed || d.GateAction != GateActionAllow {
				t.Errorf("CheckLifecycle(%q -> %q) = %+v, want allowed", step[0], step[1], d)
			}
		}

		// Valid progression through monotonic subset lifecycle.
		if d := ev.CheckLifecycle("short-flow", StageExecuteSession, StageShipDeliverable); !d.Allowed {
			t.Errorf("subset transition execute_session -> ship_deliverable = %+v, want allowed", d)
		}

		// Invalid transitions: skipping verify_gate, backwards, self-loop, wrong initial, unknown stages.
		invalid := [][2]LifecycleStage{
			{"", StageExecuteSession},
			{"", StageShipDeliverable},
			{StagePrepareWorkspace, StageVerifyGate},
			{StageExecuteSession, StageShipDeliverable},
			{StageShipDeliverable, StagePrepareWorkspace},
			{StageVerifyGate, StageExecuteSession},
			{StageVerifyGate, StageVerifyGate},
			{"bogus", StageExecuteSession},
			{StagePrepareWorkspace, "bogus"},
		}
		for _, step := range invalid {
			d := ev.CheckLifecycle(PresetAutonomousFeature, step[0], step[1])
			if d.Allowed || d.Reason != ReasonInvalidLifecycleTransition {
				t.Errorf("CheckLifecycle(%q -> %q) = %+v, want denied/%s", step[0], step[1], d, ReasonInvalidLifecycleTransition)
			}
		}

		// Undeclared stage in subset lifecycle is denied.
		if d := ev.CheckLifecycle("short-flow", StageExecuteSession, StageVerifyGate); d.Allowed || d.Reason != ReasonInvalidLifecycleTransition {
			t.Errorf("undeclared target stage = %+v, want denied/%s", d, ReasonInvalidLifecycleTransition)
		}
		if d := ev.CheckLifecycle("short-flow", StageVerifyGate, StageShipDeliverable); d.Allowed || d.Reason != ReasonInvalidLifecycleTransition {
			t.Errorf("undeclared source stage = %+v, want denied/%s", d, ReasonInvalidLifecycleTransition)
		}

		// Unknown workclass and nil evaluator fail closed.
		if d := ev.CheckLifecycle("does-not-exist", "", StagePrepareWorkspace); d.Allowed || d.Reason != ReasonUnknownWorkClass {
			t.Errorf("unknown workclass = %+v, want denied/%s", d, ReasonUnknownWorkClass)
		}
		var nilEval *PolicyEvaluator
		if d := nilEval.CheckLifecycle(PresetAutonomousFeature, "", StagePrepareWorkspace); d.Allowed || d.Reason != ReasonUnknownWorkClass {
			t.Errorf("nil evaluator = %+v, want denied/%s", d, ReasonUnknownWorkClass)
		}

		// Standalone EvaluateLifecycle validates inline WorkClass fail-closed.
		af, _ := cat.Get(PresetAutonomousFeature)
		if d := EvaluateLifecycle(af, StagePrepareWorkspace, StageExecuteSession); !d.Allowed {
			t.Errorf("EvaluateLifecycle valid = %+v, want allowed", d)
		}
		badWC := af.Clone()
		badWC.Lifecycle = []LifecycleStage{StageShipDeliverable, StagePrepareWorkspace}
		if d := EvaluateLifecycle(badWC, StageShipDeliverable, StagePrepareWorkspace); d.Allowed || d.Reason != ReasonInvalidWorkClass {
			t.Errorf("EvaluateLifecycle inverted = %+v, want denied/%s", d, ReasonInvalidWorkClass)
		}
	})
}

func TestParseOverlayRemovesExistingNonMandatoryBaseProtectedPath(t *testing.T) {
	// ops-repair preset explicitly contains non-mandatory ops paths like "talos/**"
	// and "terraform/prod/**". An operator deployment overlay via ParseOverlay
	// MUST be able to remove an existing non-mandatory path while retaining all
	// mandatory paths.
	base, err := LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	opsBefore, ok := base.Get(PresetOpsRepair)
	if !ok {
		t.Fatal("missing ops-repair preset")
	}
	if !slices.Contains(opsBefore.Scope.ProtectedPaths, "talos/**") {
		t.Fatalf("ops-repair preset missing expected non-mandatory path talos/**: %v", opsBefore.Scope.ProtectedPaths)
	}

	cat, err := ParseOverlay([]byte(`{
		"workclasses": {
			"ops-repair": {
				"scope": {
					"remove_protected_paths": ["talos/**"]
				}
			}
		}
	}`))
	if err != nil {
		t.Fatalf("ParseOverlay removing existing non-mandatory path talos/** failed: %v", err)
	}
	opsAfter, _ := cat.Get(PresetOpsRepair)
	if slices.Contains(opsAfter.Scope.ProtectedPaths, "talos/**") {
		t.Fatal("talos/** was not removed from ops-repair protected_paths")
	}
	if !slices.Contains(opsAfter.Scope.ProtectedPaths, ".github/CODEOWNERS") {
		t.Fatal("mandatory path .github/CODEOWNERS was dropped")
	}
	// Verify talos/controlplane.yaml is now allowed under the modified operator catalog.
	ev := NewPolicyEvaluator(cat)
	if d := ev.CheckPaths(PathCheckRequest{
		WorkClassID: PresetOpsRepair,
		Entries:     []DiffEntry{{Operation: DiffModify, Path: "talos/controlplane.yaml"}},
	}); !d.Allowed {
		t.Fatalf("talos/controlplane.yaml should be allowed after operator removed talos/**: %+v", d)
	}
}

func TestOpsRepairPresetSingleSourceOfTruthAndRepoToolAgnosticism(t *testing.T) {
	cat, err := LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	opsRepair, ok := cat.Get(PresetOpsRepair)
	if !ok {
		t.Fatal("missing ops-repair preset")
	}
	for _, want := range DefaultOpsProtectedPaths() {
		if !slices.Contains(opsRepair.Scope.ProtectedPaths, want) {
			t.Errorf("ops-repair preset missing DefaultOpsProtectedPaths() entry %q", want)
		}
	}

	// Ensure generic pkg/workclass constants and embedded presets contain ZERO
	// AEL, retired legacy orchestrator, retired cp-egress, retired Git signed-decisions, or
	// agentic-orchestration-specific paths.
	forbiddenPaths := []string{
		".ael/",
		"." + "sor" + "tie/",
		"cp-egress",
		"openspec/decisions",
		"decisions/**/decision.json",
		"environments/metal.",
		"control-plane/internal/",
		"control-plane/cmd/",
		"pkg/workclass/",
		"pkg/openspec/",
	}
	checkPatterns := func(label string, pats []string) {
		for _, p := range pats {
			lower := strings.ToLower(p)
			for _, bad := range forbiddenPaths {
				if strings.Contains(lower, bad) {
					t.Errorf("%s contains repo/tool-specific pattern %q (matched %q)", label, p, bad)
				}
			}
		}
	}
	checkPatterns("MandatorySecurityBoundaryPaths", MandatorySecurityBoundaryPaths())
	checkPatterns("MandatoryProtectedPaths", MandatoryProtectedPaths())
	checkPatterns("DefaultOpsProtectedPaths", DefaultOpsProtectedPaths())
	checkPatterns("NonProposableSecurityPaths", NonProposableSecurityPaths())

	entries, err := fs.ReadDir(PresetsFS(), "presets")
	if err != nil {
		t.Fatalf("ReadDir presets: %v", err)
	}
	for _, e := range entries {
		raw, err := fs.ReadFile(PresetsFS(), "presets/"+e.Name())
		if err != nil {
			t.Fatalf("ReadFile %s: %v", e.Name(), err)
		}
		lower := strings.ToLower(string(raw))
		for _, bad := range forbiddenPaths {
			if strings.Contains(lower, bad) {
				t.Errorf("embedded preset %s contains repo/tool-specific token %q", e.Name(), bad)
			}
		}
	}
}
