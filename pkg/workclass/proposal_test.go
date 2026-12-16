package workclass

import (
	"slices"
	"strings"
	"testing"
)

func TestArchProposalPresetDefaultsAndExclusion(t *testing.T) {
	cat, err := LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets() failed: %v", err)
	}
	wc, ok := cat.Get(PresetArchProposal)
	if !ok {
		t.Fatalf("preset %q not found", PresetArchProposal)
	}
	if wc.DeliverableAdapter != AdapterEngineering {
		t.Errorf("deliverable_adapter = %q, want %q", wc.DeliverableAdapter, AdapterEngineering)
	}
	if wc.Gates.PreExecute != GateSignedApproval {
		t.Errorf("gates.pre_execute = %q, want %q", wc.Gates.PreExecute, GateSignedApproval)
	}
	if wc.Gates.Ship != GatePRReview {
		t.Errorf("gates.ship = %q, want %q", wc.Gates.Ship, GatePRReview)
	}
	if wc.VerificationBar.RequireCI {
		t.Error("arch-proposal preset must set verification_bar.require_ci=false to avoid pre-PR CI deadlock")
	}
	if !wc.VerificationBar.RequireTests || !wc.VerificationBar.RequireLint {
		t.Error("arch-proposal preset must require local tests and lint")
	}
	if len(wc.Scope.ProposalPaths) != 0 {
		t.Errorf("generic upstream arch-proposal preset must keep scope.proposal_paths empty, got %v", wc.Scope.ProposalPaths)
	}
	if slices.Contains(DefaultAutonomousGoalWorkClasses(), PresetArchProposal) {
		t.Error("PresetArchProposal must be excluded from DefaultAutonomousGoalWorkClasses()")
	}
}

func TestProposalWorkClassForbidsAutoMergeFailClosed(t *testing.T) {
	for _, ship := range []GatePolicy{GateAutoMerge, GateAutoMergeMain} {
		// 1. Overlay attempting to set auto-merge on arch-proposal fails closed.
		raw := `{"version":"v1","workclasses":{"arch-proposal":{"gates":{"ship":"` + string(ship) + `"}}}}`
		if _, err := ParseOverlay([]byte(raw)); err == nil {
			t.Errorf("ParseOverlay allowed arch-proposal with ship=%q; want error", ship)
		}

		// 2. Overlay setting proposal_paths on an auto-mergeable class fails closed.
		rawAuto := `{"version":"v1","workclasses":{"autonomous-feature":{"gates":{"ship":"` + string(ship) + `"},"scope":{"proposal_paths":["api/proto/**"]}}}}`
		if _, err := ParseOverlay([]byte(rawAuto)); err == nil {
			t.Errorf("ParseOverlay allowed autonomous-feature with proposal_paths and ship=%q; want error", ship)
		}

		// 3. Direct EvaluateGate refuses auto-merge ShipAction on arch-proposal.
		cat, err := LoadPresets()
		if err != nil {
			t.Fatalf("LoadPresets: %v", err)
		}
		wc, _ := cat.Get(PresetArchProposal)
		dec := EvaluateGate(wc, GateRequest{
			Phase:              GatePhaseShip,
			ShipAction:         ship,
			VerificationPassed: true,
			PRReviewed:         true,
			HumanApproved:      true,
			SignedApproved:     true,
		})
		if dec.Allowed {
			t.Errorf("EvaluateGate allowed ShipAction=%q on arch-proposal; want deny", ship)
		}
	}
}

func TestProposalPathsRejectNonProposableSecurityRootsAndWildcards(t *testing.T) {
	rejectedGlobs := []string{
		"**",
		"*",
		".github/**",
		".github/workflows/**",
		".github/workflows/ci.yml",
		".github/CODEOWNERS",
		".github/scripts/**",
		".forgejo/workflows/**",
		"pkg/**",
		"pkg/workclass/**",
		"workclasses.json",
		"**/workclasses.*",
		"**/workclass*.yaml",
		"control-plane/**",
		"control-plane/internal/egress/**",
		"control-plane/internal/egress/sub/*.go",
		"control-plane/cmd/ao-control/**",
		"control-plane/internal/api/http/**",
		"control-plane/internal/tokens/**",
		"control-plane/internal/filespolicy/**",
		"**/keys.yaml",
		"keys.yaml",
		"**/allowed_signers",
		"**/signing/**",
		"**/*cosign*",
		"**/nono/**",
		"**/auth/**",
		"auth/sub/*.go",
		"**/rbac/**",
		"**/pomerium/**",
		"**/oidc/**",
		"**/oauth/**",
		"**/jwt/**",
		"flux/**",
		"flux/prod/**",
		"**/flux-system/**",
		"deploy/**",
		"deploy/environments/metal.yml",
		"**/environments/metal.yaml",
		"**/*.yml",
		"**/*.json",
		"**/*.go",
	}

	for _, pat := range rejectedGlobs {
		raw := `{"version":"v1","workclasses":{"arch-proposal":{"scope":{"proposal_paths":["` + pat + `"]}}}}`
		_, err := ParseOverlay([]byte(raw))
		if err == nil {
			t.Errorf("ParseOverlay accepted non-proposable security-root glob %q; want error", pat)
			continue
		}
		if !strings.Contains(err.Error(), "non-proposable security root") {
			t.Errorf("ParseOverlay(%q) error = %q; want mention of non-proposable security root", pat, err.Error())
		}
	}
}

func TestProposalPathsOverlayPrecedenceAndBoundaryIsolation(t *testing.T) {
	overlayJSON := `{
		"version": "v1",
		"protected_paths": [
			"api/proto/**",
			"docs/adr/**"
		],
		"workclasses": {
			"arch-proposal": {
				"scope": {
					"repos": ["example/service"],
					"proposal_paths": ["api/proto/**", "specs/boundaries/*.yaml"]
				}
			}
		}
	}`
	cat, err := ParseOverlay([]byte(overlayJSON))
	if err != nil {
		t.Fatalf("ParseOverlay valid generic proposal overlay failed: %v", err)
	}
	eval := NewPolicyEvaluator(cat)

	// 1. Non-proposal WorkClass (autonomous-feature) remains hard-blocked on global protected_paths.
	autoDec := eval.CheckPaths(PathCheckRequest{
		WorkClassID: PresetAutonomousFeature,
		Repo:        "example/service",
		Entries: []DiffEntry{
			{Operation: DiffModify, Path: "api/proto/v1/service.proto"},
		},
	})
	if autoDec.Allowed || autoDec.Reason != ReasonProtectedPath {
		t.Fatalf("autonomous-feature on api/proto/** = %+v, want denied (%s)", autoDec, ReasonProtectedPath)
	}

	// 2. arch-proposal permits configured proposal_paths + normal source stubs in the same PR.
	propDec := eval.CheckPaths(PathCheckRequest{
		WorkClassID: PresetArchProposal,
		Repo:        "example/service",
		Entries: []DiffEntry{
			{Operation: DiffModify, Path: "api/proto/v1/service.proto"},
			{Operation: DiffAdd, Path: "specs/boundaries/contracts.yaml"},
			{Operation: DiffAdd, Path: "internal/service/contract_stub.go"},
		},
	})
	if !propDec.Allowed {
		t.Fatalf("arch-proposal on configured proposal_paths failed: %+v", propDec)
	}

	// 3. arch-proposal STILL blocks other protected_paths not opted into proposal_paths.
	blockedProtected := eval.CheckPaths(PathCheckRequest{
		WorkClassID: PresetArchProposal,
		Repo:        "example/service",
		Entries: []DiffEntry{
			{Operation: DiffModify, Path: "api/proto/v1/service.proto"},
			{Operation: DiffModify, Path: "docs/adr/0001-record.md"},
		},
	})
	if blockedProtected.Allowed || blockedProtected.Reason != ReasonProtectedPath {
		t.Fatalf("arch-proposal on non-opted protected path docs/adr/** = %+v, want denied", blockedProtected)
	}

	// 4. arch-proposal STILL blocks every non-proposable security root (defense-in-depth).
	blockedSec := eval.CheckPaths(PathCheckRequest{
		WorkClassID: PresetArchProposal,
		Repo:        "example/service",
		Entries: []DiffEntry{
			{Operation: DiffModify, Path: ".github/workflows/ci.yml"},
		},
	})
	if blockedSec.Allowed || blockedSec.Reason != ReasonProtectedPath {
		t.Fatalf("arch-proposal on .github/workflows/ci.yml = %+v, want denied", blockedSec)
	}

	// 5. MatchProposalPaths returns sorted canonical paths matching proposal_paths only.
	wc, _ := cat.Get(PresetArchProposal)
	touched := MatchProposalPaths(wc, []DiffEntry{
		{Operation: DiffAdd, Path: "internal/service/contract_stub.go"},
		{Operation: DiffModify, Path: "specs/boundaries/contracts.yaml"},
		{Operation: DiffRename, OldPath: "api/proto/v1/old.proto", NewPath: "api/proto/v1/new.proto"},
	})
	wantTouched := []string{
		"api/proto/v1/new.proto",
		"api/proto/v1/old.proto",
		"specs/boundaries/contracts.yaml",
	}
	if !slices.Equal(touched, wantTouched) {
		t.Errorf("MatchProposalPaths() = %v, want %v", touched, wantTouched)
	}
}
