package workclass

import (
	"math"
	"slices"
	"sync"
	"testing"
	"time"
)

func mustLoadDefaultEvaluator(t *testing.T) *PolicyEvaluator {
	t.Helper()
	cat, err := LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	return NewPolicyEvaluator(cat)
}

func TestPolicyEvaluatorFailClosedOnNilOrUnknown(t *testing.T) {
	var nilEval *PolicyEvaluator
	emptyEval := NewPolicyEvaluator(nil)
	validEval := mustLoadDefaultEvaluator(t)

	for name, ev := range map[string]*PolicyEvaluator{
		"nil_evaluator": nilEval,
		"nil_catalog":   emptyEval,
		"unknown_id":    validEval,
	} {
		t.Run(name, func(t *testing.T) {
			id := "nonexistent-workclass"
			if name != "unknown_id" {
				id = PresetAutonomousFeature
			}
			if d := ev.CheckTrigger(TriggerRequest{WorkClassID: id, Trigger: TriggerManual}); d.Allowed || d.Reason != ReasonUnknownWorkClass {
				t.Errorf("CheckTrigger = %+v, want denied/%s", d, ReasonUnknownWorkClass)
			}
			if d := ev.CheckGate(GateRequest{WorkClassID: id, Phase: GatePhasePreExecute}); d.Allowed || d.Reason != ReasonUnknownWorkClass {
				t.Errorf("CheckGate = %+v, want denied/%s", d, ReasonUnknownWorkClass)
			}
			if d := ev.CheckPaths(PathCheckRequest{WorkClassID: id, Entries: []DiffEntry{{Path: "README.md"}}}); d.Allowed || d.Reason != ReasonUnknownWorkClass {
				t.Errorf("CheckPaths = %+v, want denied/%s", d, ReasonUnknownWorkClass)
			}
			if d := ev.CheckSpawn(SpawnRequest{WorkClassID: id}); d.Allowed || d.Reason != ReasonUnknownWorkClass {
				t.Errorf("CheckSpawn = %+v, want denied/%s", d, ReasonUnknownWorkClass)
			}
		})
	}
}

func TestCheckTrigger(t *testing.T) {
	cat, err := ParseOverlay([]byte(`{
		"workclasses": {
			"autonomous-feature": {
				"scope": { "repos": ["example/repo-a"] }
			}
		}
	}`))
	if err != nil {
		t.Fatalf("ParseOverlay: %v", err)
	}
	ev := NewPolicyEvaluator(cat)

	// Allowed trigger + allowed repo.
	d := ev.CheckTrigger(TriggerRequest{
		WorkClassID: PresetAutonomousFeature,
		Trigger:     TriggerHumanSigned,
		Repo:        "example/repo-a",
	})
	if !d.Allowed || d.Reason != ReasonNone {
		t.Fatalf("expected allowed, got %+v", d)
	}

	// Disallowed trigger for arch-boundary.
	d = ev.CheckTrigger(TriggerRequest{
		WorkClassID: PresetArchBoundary,
		Trigger:     TriggerAlert,
	})
	if d.Allowed || d.Reason != ReasonTriggerNotAllowed || d.Escalation != EscalationHalt {
		t.Fatalf("expected trigger_not_allowed with halt escalation, got %+v", d)
	}

	// Unknown trigger fails closed.
	d = ev.CheckTrigger(TriggerRequest{
		WorkClassID: PresetOpsTriage,
		Trigger:     Trigger("unknown_source"),
	})
	if d.Allowed || d.Reason != ReasonUnknownTrigger {
		t.Fatalf("expected unknown_trigger, got %+v", d)
	}

	// Out-of-scope repository denied.
	d = ev.CheckTrigger(TriggerRequest{
		WorkClassID: PresetAutonomousFeature,
		Trigger:     TriggerHumanSigned,
		Repo:        "example/repo-b",
	})
	if d.Allowed || d.Reason != ReasonRepoOutOfScope {
		t.Fatalf("expected repo_out_of_scope, got %+v", d)
	}
}

func TestCheckGateResolution(t *testing.T) {
	cat, err := ParseOverlay([]byte(`{
		"workclasses": {
			"disabled-class": {
				"deliverable_adapter": "ops",
				"triggers": ["manual"],
				"lifecycle": ["prepare_workspace"],
				"gates": { "pre_execute": "deny", "ship": "deny" },
				"budget": {
					"max_usd": 1, "max_wall_clock": "5m", "max_retries": 1,
					"max_open_prs": 1, "max_spawn_depth": 1, "concurrency": 1
				},
				"escalation": {
					"on_failure": "halt", "on_budget_exceed": "halt", "on_policy_denial": "halt"
				}
			},
			"human-ship-class": {
				"deliverable_adapter": "engineering",
				"triggers": ["manual"],
				"lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
				"gates": { "pre_execute": "human_approval", "ship": "human_approval" },
				"verification_bar": { "require_tests": true },
				"budget": {
					"max_usd": 5, "max_wall_clock": "30m", "max_retries": 1,
					"max_open_prs": 1, "max_spawn_depth": 1, "concurrency": 1
				},
				"escalation": {
					"on_failure": "human_review", "on_budget_exceed": "halt", "on_policy_denial": "human_review"
				}
			},
			"auto-merge-main-no-bar": {
				"deliverable_adapter": "engineering",
				"triggers": ["manual"],
				"lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
				"gates": { "pre_execute": "auto", "ship": "auto_merge_main" },
				"verification_bar": {},
				"budget": {
					"max_usd": 5, "max_wall_clock": "30m", "max_retries": 1,
					"max_open_prs": 1, "max_spawn_depth": 1, "concurrency": 1
				},
				"escalation": {
					"on_failure": "human_review", "on_budget_exceed": "halt", "on_policy_denial": "human_review"
				}
			}
		}
	}`))
	if err != nil {
		t.Fatalf("ParseOverlay: %v", err)
	}
	ev := NewPolicyEvaluator(cat)

	cases := []struct {
		name       string
		req        GateRequest
		wantAllow  bool
		wantReason DenialReason
		wantAction GateAction
	}{
		{
			name:       "pre_execute_auto_allowed",
			req:        GateRequest{WorkClassID: PresetOpsTriage, Phase: GatePhasePreExecute},
			wantAllow:  true,
			wantAction: GateActionAllow,
		},
		{
			name: "pre_execute_auto_blocked_by_protected_paths_without_arch_boundary",
			req: GateRequest{
				WorkClassID:           PresetOpsTriage,
				Phase:                 GatePhasePreExecute,
				TouchesProtectedPaths: true,
			},
			wantAllow:  false,
			wantReason: ReasonProtectedPath,
			wantAction: GateActionDeny,
		},
		{
			name: "pre_execute_human_approval_waits",
			req: GateRequest{
				WorkClassID: PresetOpsRepair,
				Phase:       GatePhasePreExecute,
			},
			wantAllow:  false,
			wantReason: ReasonApprovalRequired,
			wantAction: GateActionWaitHuman,
		},
		{
			name: "pre_execute_human_approval_granted",
			req: GateRequest{
				WorkClassID:   PresetOpsRepair,
				Phase:         GatePhasePreExecute,
				HumanApproved: true,
			},
			wantAllow:  true,
			wantAction: GateActionAllow,
		},
		{
			name: "pre_execute_signed_approval_rejects_unsigned_human_approval",
			req: GateRequest{
				WorkClassID:   PresetArchBoundary,
				Phase:         GatePhasePreExecute,
				HumanApproved: true,
			},
			wantAllow:  false,
			wantReason: ReasonSignedApprovalReq,
			wantAction: GateActionWaitSigned,
		},
		{
			name: "pre_execute_signed_approval_granted",
			req: GateRequest{
				WorkClassID:                PresetArchBoundary,
				Phase:                      GatePhasePreExecute,
				TouchesProtectedPaths:      true,
				ArchBoundarySignedApproval: true,
			},
			wantAllow:  true,
			wantAction: GateActionAllow,
		},
		{
			name: "pre_execute_deny",
			req: GateRequest{
				WorkClassID:    "disabled-class",
				Phase:          GatePhasePreExecute,
				SignedApproved: true,
			},
			wantAllow:  false,
			wantReason: ReasonGateDenied,
			wantAction: GateActionDeny,
		},
		{
			name: "ship_auto_merge_requires_verification_bar",
			req: GateRequest{
				WorkClassID:        PresetAutonomousFeature,
				Phase:              GatePhaseShip,
				VerificationPassed: false,
				ShipAction:         GateAutoMerge,
			},
			wantAllow:  false,
			wantReason: ReasonVerificationFailed,
			wantAction: GateActionDeny,
		},
		{
			name: "ship_auto_merge_main_always_requires_verification_passed",
			req: GateRequest{
				WorkClassID:        "auto-merge-main-no-bar",
				Phase:              GatePhaseShip,
				VerificationPassed: false,
				ShipAction:         GateAutoMergeMain,
			},
			wantAllow:  false,
			wantReason: ReasonVerificationFailed,
			wantAction: GateActionDeny,
		},
		{
			name: "ship_auto_merge_main_allowed_when_verified",
			req: GateRequest{
				WorkClassID:        "auto-merge-main-no-bar",
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				ShipAction:         GateAutoMergeMain,
			},
			wantAllow:  true,
			wantAction: GateActionAllow,
		},
		{
			name: "ship_auto_merge_allowed_when_verified_and_clean",
			req: GateRequest{
				WorkClassID:        PresetAutonomousFeature,
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				ShipAction:         GateAutoMerge,
			},
			wantAllow:  true,
			wantAction: GateActionAllow,
		},
		{
			name: "ship_auto_merge_refused_on_protected_paths_without_arch_boundary",
			req: GateRequest{
				WorkClassID:           PresetAutonomousFeature,
				Phase:                 GatePhaseShip,
				VerificationPassed:    true,
				TouchesProtectedPaths: true,
				ShipAction:            GateAutoMerge,
			},
			wantAllow:  false,
			wantReason: ReasonProtectedPath,
			wantAction: GateActionDeny,
		},
		{
			name: "ship_pr_review_refuses_auto_merge",
			req: GateRequest{
				WorkClassID:        PresetOpsRepair,
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				PRReviewed:         true,
				ShipAction:         GateAutoMerge,
			},
			wantAllow:  false,
			wantReason: ReasonReviewRequired,
			wantAction: GateActionOpenPR,
		},
		{
			name: "ship_pr_review_refuses_auto_merge_main",
			req: GateRequest{
				WorkClassID:        PresetOpsRepair,
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				PRReviewed:         true,
				ShipAction:         GateAutoMergeMain,
			},
			wantAllow:  false,
			wantReason: ReasonReviewRequired,
			wantAction: GateActionOpenPR,
		},
		{
			name: "ship_pr_review_waits_without_review",
			req: GateRequest{
				WorkClassID:        PresetOpsRepair,
				Phase:              GatePhaseShip,
				VerificationPassed: true,
			},
			wantAllow:  false,
			wantReason: ReasonReviewRequired,
			wantAction: GateActionOpenPR,
		},
		{
			name: "ship_pr_review_allowed_after_review",
			req: GateRequest{
				WorkClassID:        PresetOpsRepair,
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				PRReviewed:         true,
			},
			wantAllow:  true,
			wantAction: GateActionAllow,
		},
		{
			name: "ship_human_approval_waits_and_forbids_auto_merge",
			req: GateRequest{
				WorkClassID:        "human-ship-class",
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				HumanApproved:      true,
				ShipAction:         GateAutoMerge,
			},
			wantAllow:  false,
			wantReason: ReasonApprovalRequired,
			wantAction: GateActionWaitHuman,
		},
		{
			name: "ship_human_approval_allowed_when_approved",
			req: GateRequest{
				WorkClassID:        "human-ship-class",
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				HumanApproved:      true,
			},
			wantAllow:  true,
			wantAction: GateActionAllow,
		},
		{
			name: "ship_signed_approval_waits_and_forbids_auto_merge",
			req: GateRequest{
				WorkClassID:        PresetReleaseSteward,
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				HumanApproved:      true,
			},
			wantAllow:  false,
			wantReason: ReasonSignedApprovalReq,
			wantAction: GateActionWaitSigned,
		},
		{
			name: "ship_signed_approval_allowed_when_signed",
			req: GateRequest{
				WorkClassID:        PresetReleaseSteward,
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				SignedApproved:     true,
			},
			wantAllow:  true,
			wantAction: GateActionAllow,
		},
		{
			name: "ship_report_only_allows_report",
			req: GateRequest{
				WorkClassID: PresetResearchSpike,
				Phase:       GatePhaseShip,
				ShipAction:  GateReportOnly,
			},
			wantAllow:  true,
			wantAction: GateActionReportOnly,
		},
		{
			name: "ship_report_only_refuses_auto_merge",
			req: GateRequest{
				WorkClassID: PresetResearchSpike,
				Phase:       GatePhaseShip,
				ShipAction:  GateAutoMerge,
			},
			wantAllow:  false,
			wantReason: ReasonReportOnly,
			wantAction: GateActionReportOnly,
		},
		{
			name: "ship_deny",
			req: GateRequest{
				WorkClassID:    "disabled-class",
				Phase:          GatePhaseShip,
				SignedApproved: true,
			},
			wantAllow:  false,
			wantReason: ReasonGateDenied,
			wantAction: GateActionDeny,
		},
		{
			name: "ship_unknown_action_fails_closed",
			req: GateRequest{
				WorkClassID:        PresetOpsRepair,
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				PRReviewed:         true,
				ShipAction:         GatePolicy("force_push"),
			},
			wantAllow:  false,
			wantReason: ReasonGateDenied,
			wantAction: GateActionDeny,
		},
		{
			name: "ship_deny_action_fails_closed",
			req: GateRequest{
				WorkClassID:        PresetReleaseSteward,
				Phase:              GatePhaseShip,
				VerificationPassed: true,
				SignedApproved:     true,
				ShipAction:         GateDeny,
			},
			wantAllow:  false,
			wantReason: ReasonGateDenied,
			wantAction: GateActionDeny,
		},
		{
			name: "unknown_gate_phase_fails_closed",
			req: GateRequest{
				WorkClassID: PresetAutonomousFeature,
				Phase:       GatePhase("post_merge"),
			},
			wantAllow:  false,
			wantReason: ReasonUnknownGatePhase,
			wantAction: GateActionDeny,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ev.CheckGate(tc.req)
			if got.Allowed != tc.wantAllow {
				t.Fatalf("Allowed = %v, want %v (decision: %+v)", got.Allowed, tc.wantAllow, got)
			}
			if got.Reason != tc.wantReason {
				t.Fatalf("Reason = %q, want %q (decision: %+v)", got.Reason, tc.wantReason, got)
			}
			if got.GateAction != tc.wantAction {
				t.Fatalf("GateAction = %q, want %q (decision: %+v)", got.GateAction, tc.wantAction, got)
			}
		})
	}
}

func TestEvaluateInlineWorkClass(t *testing.T) {
	wc := WorkClass{
		ID:                 PresetAutonomousFeature,
		DeliverableAdapter: AdapterEngineering,
		Gates: Gates{
			PreExecute: GateAuto,
			Ship:       GateAutoMergeMain,
		},
		VerificationBar: VerificationBar{
			RequireTests:             true,
			RequireAdversarialReview: true,
			RequireDevVMProof:        true,
		},
	}
	if dec := EvaluateGate(wc, GateRequest{Phase: GatePhasePreExecute}); !dec.Allowed {
		t.Fatalf("EvaluateGate pre_execute = %+v, want allowed", dec)
	}
	if dec := EvaluateGate(wc, GateRequest{Phase: GatePhaseShip, ShipAction: GateAutoMergeMain, VerificationPassed: false}); dec.Allowed || dec.Reason != ReasonVerificationFailed {
		t.Fatalf("EvaluateGate unverified ship = %+v, want denied/%s", dec, ReasonVerificationFailed)
	}
	if dec := EvaluatePaths(wc, PathCheckRequest{Entries: []DiffEntry{{Path: ".ael/system.k"}}}); dec.Allowed || dec.Reason != ReasonProtectedPath {
		t.Fatalf("EvaluatePaths mandatory boundary = %+v, want denied/%s", dec, ReasonProtectedPath)
	}

	bad := WorkClass{ID: "INVALID ID", Gates: Gates{PreExecute: GateAuto, Ship: GatePRReview}}
	if dec := EvaluateGate(bad, GateRequest{Phase: GatePhasePreExecute}); dec.Allowed || dec.Reason != ReasonInvalidWorkClass {
		t.Fatalf("EvaluateGate invalid workclass = %+v, want denied/%s", dec, ReasonInvalidWorkClass)
	}
	if dec := EvaluatePaths(bad, PathCheckRequest{Entries: []DiffEntry{{Path: "README.md"}}}); dec.Allowed || dec.Reason != ReasonInvalidWorkClass {
		t.Fatalf("EvaluatePaths invalid workclass = %+v, want denied/%s", dec, ReasonInvalidWorkClass)
	}
}

func TestCheckPathsProtectedRenamesAndTraversal(t *testing.T) {
	cat, err := ParseOverlay([]byte(`{
		"protected_paths": ["deploy/prod/**"],
		"workclasses": {
			"autonomous-feature": {
				"scope": {
					"repos": ["example/service"],
					"add_protected_paths": ["security/keys/*.pem"]
				}
			}
		}
	}`))
	if err != nil {
		t.Fatalf("ParseOverlay: %v", err)
	}
	ev := NewPolicyEvaluator(cat)

	t.Run("normal_unprotected_paths_allowed", func(t *testing.T) {
		d := ev.CheckPaths(PathCheckRequest{
			WorkClassID: PresetAutonomousFeature,
			Repo:        "example/service",
			Entries: []DiffEntry{
				{Operation: DiffModify, Path: "internal/app/handler.go"},
				{Operation: DiffAdd, NewPath: "internal/app/handler_test.go"},
				{Operation: DiffRename, OldPath: "docs/old.md", NewPath: "docs/new.md"},
			},
		})
		if !d.Allowed {
			t.Fatalf("expected allowed, got %+v", d)
		}
	})

	t.Run("protected_path_matches_and_case_insensitive_canonicalization", func(t *testing.T) {
		protectedSamples := []string{
			"workclass.json",
			"config/workclass-prod.json",
			"config/WORKCLASS.YAML",
			"config/workclass.yml",
			"pkg/workclass/schema.go",
			"./PKG/WorkClass/evaluator.go",
			"pkg/openspec/validate.go",
			".ael/system.k",
			".ael/ael.lock",
			"control-plane/internal/workclass/schema.go",
			"control-plane/internal/egress/quota.go",
			"control-plane/cmd/ao-control/main.go",
			"control-plane/cmd/cp-egress/main.go",
			".github/workflows/ci.yml",
			"./.forgejo/workflows/release.yaml",
			"control-plane/nono/egress-profile.json",
			"k8s/dev/NetworkPolicy.yaml",
			"k8s/rbac/ClusterRole.yaml",
			"deploy/auth/oidc.yaml",
			"deploy/pomerium/config.yaml",
			"deploy/oauth/client.yaml",
			"deploy/jwt/signer.go",
			"deploy/signing/cosign-policy.yaml",
			"deploy/dev/quotas.yaml",
			"openspec/keys.yaml",
			"BOUNDARIES.md",
			"boundaries.md",
			"flux/prod/kustomization.yaml",
			"clusters/prod/flux-system/gotk-sync.yaml",
			"deploy/environments/metal.yml",
			"deploy/prod/values.yaml",
			"security/keys/signing.pem",
		}
		for _, p := range protectedSamples {
			d := ev.CheckPaths(PathCheckRequest{
				WorkClassID: PresetAutonomousFeature,
				Entries:     []DiffEntry{{Operation: DiffModify, Path: p}},
			})
			if d.Allowed || d.Reason != ReasonProtectedPath || len(d.Violations) != 1 {
				t.Errorf("path %q: got %+v, want denied/%s", p, d, ReasonProtectedPath)
			}

			// Allowed when arch-boundary signed approval is present.
			dApproved := ev.CheckPaths(PathCheckRequest{
				WorkClassID:                PresetAutonomousFeature,
				Entries:                    []DiffEntry{{Operation: DiffModify, Path: p}},
				ArchBoundarySignedApproval: true,
			})
			if !dApproved.Allowed {
				t.Errorf("path %q with arch-boundary signed approval: got %+v, want allowed", p, dApproved)
			}
		}
	})

	t.Run("rename_checks_both_old_and_new_paths", func(t *testing.T) {
		// Moving a protected file out to an unprotected location must be denied.
		dOut := ev.CheckPaths(PathCheckRequest{
			WorkClassID: PresetAutonomousFeature,
			Entries: []DiffEntry{{
				Operation: DiffRename,
				OldPath:   "pkg/workclass/schema.go",
				NewPath:   "docs/moved.txt",
			}},
		})
		if dOut.Allowed || dOut.Reason != ReasonProtectedPath {
			t.Fatalf("rename out of protected path = %+v, want denied/%s", dOut, ReasonProtectedPath)
		}

		// Moving an unprotected file into a protected location must be denied.
		dIn := ev.CheckPaths(PathCheckRequest{
			WorkClassID: PresetAutonomousFeature,
			Entries: []DiffEntry{{
				Operation: DiffRename,
				OldPath:   "docs/draft.json",
				NewPath:   "deploy/workclass-node.json",
			}},
		})
		if dIn.Allowed || dIn.Reason != ReasonProtectedPath {
			t.Fatalf("rename into protected path = %+v, want denied/%s", dIn, ReasonProtectedPath)
		}

		// Copy into protected path must be denied.
		dCopy := ev.CheckPaths(PathCheckRequest{
			WorkClassID: PresetAutonomousFeature,
			Entries: []DiffEntry{{
				Operation: DiffCopy,
				OldPath:   "docs/template.yml",
				NewPath:   ".github/workflows/injected.yml",
			}},
		})
		if dCopy.Allowed || dCopy.Reason != ReasonProtectedPath {
			t.Fatalf("copy into protected path = %+v, want denied/%s", dCopy, ReasonProtectedPath)
		}

		// Implicit rename (empty Operation with both OldPath and NewPath) checks both.
		dImplicit := ev.CheckPaths(PathCheckRequest{
			WorkClassID: PresetAutonomousFeature,
			Entries: []DiffEntry{{
				OldPath: "deploy/prod/config.yaml",
				NewPath: "docs/safe.yaml",
			}},
		})
		if dImplicit.Allowed || dImplicit.Reason != ReasonProtectedPath {
			t.Fatalf("implicit rename = %+v, want denied/%s", dImplicit, ReasonProtectedPath)
		}

		// Rename missing OldPath or NewPath fails closed.
		dBadRename := ev.CheckPaths(PathCheckRequest{
			WorkClassID: PresetAutonomousFeature,
			Entries:     []DiffEntry{{Operation: DiffRename, OldPath: "a.go"}},
		})
		if dBadRename.Allowed || dBadRename.Reason != ReasonMalformedPath {
			t.Fatalf("incomplete rename = %+v, want denied/%s", dBadRename, ReasonMalformedPath)
		}

		// Rename with smuggled protected Path field is still inspected.
		dSmuggled := ev.CheckPaths(PathCheckRequest{
			WorkClassID: PresetAutonomousFeature,
			Entries: []DiffEntry{{
				Operation: DiffRename,
				OldPath:   "docs/a.md",
				NewPath:   "docs/b.md",
				Path:      "workclass.json",
			}},
		})
		if dSmuggled.Allowed || dSmuggled.Reason != ReasonProtectedPath {
			t.Fatalf("rename with smuggled Path = %+v, want denied/%s", dSmuggled, ReasonProtectedPath)
		}
	})

	t.Run("traversal_and_malformed_paths_always_fail_closed", func(t *testing.T) {
		traversalCases := []string{
			"../workclass.json",
			"a/../../etc/passwd",
			"a/../b.go",
			"..",
			"foo/bar/..",
		}
		for _, p := range traversalCases {
			// Even with ArchBoundarySignedApproval=true, traversal must fail closed.
			d := ev.CheckPaths(PathCheckRequest{
				WorkClassID:                PresetArchBoundary,
				Entries:                    []DiffEntry{{Path: p}},
				ArchBoundarySignedApproval: true,
			})
			if d.Allowed || d.Reason != ReasonPathTraversal {
				t.Errorf("traversal path %q = %+v, want denied/%s", p, d, ReasonPathTraversal)
			}
		}

		malformedCases := []string{
			"",
			"   ",
			".",
			"./.",
			"/etc/passwd",
			"dir/",
			`pkg\workclass\schema.go`,
			"foo\x00bar.go",
			"foo\nbar.go",
			"C:/workclass.json",
		}
		for _, p := range malformedCases {
			d := ev.CheckPaths(PathCheckRequest{
				WorkClassID:                PresetArchBoundary,
				Entries:                    []DiffEntry{{Path: p}},
				ArchBoundarySignedApproval: true,
			})
			if d.Allowed || (d.Reason != ReasonMalformedPath && d.Reason != ReasonPathTraversal) {
				t.Errorf("malformed path %q = %+v, want denied malformed/traversal", p, d)
			}
		}

		// Unknown diff operation fails closed.
		dOp := ev.CheckPaths(PathCheckRequest{
			WorkClassID: PresetAutonomousFeature,
			Entries:     []DiffEntry{{Operation: DiffOperation("chmod"), Path: "README.md"}},
		})
		if dOp.Allowed || dOp.Reason != ReasonMalformedPath {
			t.Fatalf("unknown op = %+v, want denied/%s", dOp, ReasonMalformedPath)
		}
	})

	t.Run("repo_out_of_scope_denied", func(t *testing.T) {
		d := ev.CheckPaths(PathCheckRequest{
			WorkClassID: PresetAutonomousFeature,
			Repo:        "example/other-repo",
			Entries:     []DiffEntry{{Path: "README.md"}},
		})
		if d.Allowed || d.Reason != ReasonRepoOutOfScope {
			t.Fatalf("repo out of scope = %+v, want denied/%s", d, ReasonRepoOutOfScope)
		}
	})
}

func TestCheckSecurityBoundaries(t *testing.T) {
	blocked, rules := CheckSecurityBoundaries([]string{
		"worker-daemon/internal/flows/forward.go",
		"k8s/dev/NetworkPolicy.yaml",
		".ael/ael.lock",
		"../escape.go",
	})
	for _, want := range []string{"k8s/dev/NetworkPolicy.yaml", ".ael/ael.lock", "../escape.go"} {
		if !slices.Contains(blocked, want) {
			t.Errorf("CheckSecurityBoundaries missing blocked path %q in %v", want, blocked)
		}
	}
	if slices.Contains(blocked, "worker-daemon/internal/flows/forward.go") {
		t.Errorf("safe path unexpectedly blocked: %v", blocked)
	}
	if len(rules) < 3 {
		t.Errorf("expected >= 3 matched rules, got %v", rules)
	}
}

func TestMatchGlobEdgeCases(t *testing.T) {
	cases := []struct {
		pattern string
		path    string
		want    bool
	}{
		{"**/workclass*.json", "workclass.json", true},
		{"**/workclass*.json", "a/b/c/workclass-node.json", true},
		{"**/workclass*.json", "a/b/other.json", false},
		{"pkg/workclass/**", "pkg/workclass/schema.go", true},
		{"pkg/workclass/**", "PKG/WorkClass/presets/ops-triage.json", true},
		{"pkg/workclass/**", "pkg/workclass2/schema.go", false},
		{"**/*networkpolicy*", "k8s/dev/NetworkPolicy.yaml", true},
		{"a/**/b/**/c", "a/b/c", true},
		{"a/**/b/**/c", "a/x/y/b/z/c", true},
		{"a/**/b/**/c", "a/x/b/z/d", false},
		{"config/env-?.json", "config/env-1.json", true},
		{"config/env-?.json", "config/env-12.json", false},
		{"**/**/**/**/**", "a/b/c/d/e/f/g/h/i/j", true},
	}
	for _, tc := range cases {
		got, err := MatchGlob(tc.pattern, tc.path)
		if err != nil {
			t.Fatalf("MatchGlob(%q, %q) unexpected error: %v", tc.pattern, tc.path, err)
		}
		if got != tc.want {
			t.Errorf("MatchGlob(%q, %q) = %v, want %v", tc.pattern, tc.path, got, tc.want)
		}
	}
}

func TestCheckSpawnCapsAndDeterminism(t *testing.T) {
	ev := mustLoadDefaultEvaluator(t)
	// autonomous-feature preset:
	// max_usd=15, max_wall_clock=1h30m, max_retries=3, max_open_prs=5, max_spawn_depth=2, concurrency=3.

	cases := []struct {
		name       string
		req        SpawnRequest
		wantAllow  bool
		wantReason DenialReason
	}{
		{
			name: "within_all_caps",
			req: SpawnRequest{
				WorkClassID:  PresetAutonomousFeature,
				ActiveRuns:   2,
				OpenPRs:      4,
				SpawnDepth:   2,
				Retries:      2,
				SpentUSD:     10.0,
				EstimatedUSD: 5.0,
				Elapsed:      89 * time.Minute,
			},
			wantAllow: true,
		},
		{
			name: "spawn_depth_exceeded",
			req: SpawnRequest{
				WorkClassID: PresetAutonomousFeature,
				SpawnDepth:  3,
			},
			wantAllow:  false,
			wantReason: ReasonSpawnDepthExceeded,
		},
		{
			name: "concurrency_limit_reached",
			req: SpawnRequest{
				WorkClassID: PresetAutonomousFeature,
				ActiveRuns:  3,
			},
			wantAllow:  false,
			wantReason: ReasonConcurrencyExceeded,
		},
		{
			name: "open_prs_limit_reached",
			req: SpawnRequest{
				WorkClassID: PresetAutonomousFeature,
				OpenPRs:     5,
			},
			wantAllow:  false,
			wantReason: ReasonOpenPRsExceeded,
		},
		{
			name: "retries_limit_reached",
			req: SpawnRequest{
				WorkClassID: PresetAutonomousFeature,
				Retries:     3,
			},
			wantAllow:  false,
			wantReason: ReasonRetriesExceeded,
		},
		{
			name: "spent_usd_reached_max",
			req: SpawnRequest{
				WorkClassID: PresetAutonomousFeature,
				SpentUSD:    15.0,
			},
			wantAllow:  false,
			wantReason: ReasonBudgetExceeded,
		},
		{
			name: "projected_usd_exceeds_max",
			req: SpawnRequest{
				WorkClassID:  PresetAutonomousFeature,
				SpentUSD:     14.0,
				EstimatedUSD: 1.01,
			},
			wantAllow:  false,
			wantReason: ReasonBudgetExceeded,
		},
		{
			name: "wall_clock_exceeded",
			req: SpawnRequest{
				WorkClassID: PresetAutonomousFeature,
				Elapsed:     90 * time.Minute,
			},
			wantAllow:  false,
			wantReason: ReasonWallClockExceeded,
		},
		{
			name: "negative_counter_rejected",
			req: SpawnRequest{
				WorkClassID: PresetAutonomousFeature,
				ActiveRuns:  -1,
			},
			wantAllow:  false,
			wantReason: ReasonInvalidRequest,
		},
		{
			name: "nan_usd_rejected",
			req: SpawnRequest{
				WorkClassID: PresetAutonomousFeature,
				SpentUSD:    math.NaN(),
			},
			wantAllow:  false,
			wantReason: ReasonInvalidRequest,
		},
		{
			name: "inf_usd_rejected",
			req: SpawnRequest{
				WorkClassID:  PresetAutonomousFeature,
				EstimatedUSD: math.Inf(1),
			},
			wantAllow:  false,
			wantReason: ReasonInvalidRequest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ev.CheckSpawn(tc.req)
			if got.Allowed != tc.wantAllow || got.Reason != tc.wantReason {
				t.Fatalf("CheckSpawn = %+v, want allowed=%v reason=%q", got, tc.wantAllow, tc.wantReason)
			}
		})
	}

	// Verify concurrent purity under -race.
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 50 {
				d1 := ev.CheckTrigger(TriggerRequest{WorkClassID: PresetOpsTriage, Trigger: TriggerAlert})
				d2 := ev.CheckGate(GateRequest{WorkClassID: PresetAutonomousFeature, Phase: GatePhaseShip, VerificationPassed: true, ShipAction: GateAutoMerge})
				d3 := ev.CheckPaths(PathCheckRequest{WorkClassID: PresetAutonomousFeature, Entries: []DiffEntry{{Path: "README.md"}}})
				d4 := ev.CheckSpawn(SpawnRequest{WorkClassID: PresetAutonomousFeature, ActiveRuns: 1})
				if !d1.Allowed || !d2.Allowed || !d3.Allowed || !d4.Allowed {
					t.Errorf("concurrent check unexpectedly denied: %+v %+v %+v %+v", d1, d2, d3, d4)
				}
			}
		})
	}
	wg.Wait()
}
