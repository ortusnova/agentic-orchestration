package e2e

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func repoRootFromE2ETest(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func TestCanonicalFlowsDenominatorContract(t *testing.T) {
	root := repoRootFromE2ETest(t)
	flowsPath := filepath.Join(root, "e2e", "flows.yaml")

	reg, err := LoadRegistry(flowsPath, nil)
	if err != nil {
		t.Fatalf("LoadRegistry(%s): %v", flowsPath, err)
	}

	// 1. Every behavioral_e2e flow's bound probe MUST be registered in Go.
	registered := DefaultProbeRegistry()
	for _, f := range reg.Flows {
		if f.Tier == TierBehavioralE2E {
			if _, ok := registered[f.Probe]; !ok {
				t.Errorf("behavioral_e2e flow %q references unregistered probe %q", f.ID, f.Probe)
			}
		}
	}

	// Collect all covered values across namespaces.
	covered := map[string]map[string]bool{}
	for _, f := range reg.Flows {
		for ns, vals := range f.Covers {
			if covered[ns] == nil {
				covered[ns] = map[string]bool{}
			}
			for _, v := range vals {
				covered[ns][v] = true
			}
		}
	}

	// 2. All 5 canonical steward workflows MUST appear in covers.workflows.
	canonicalStewards := []string{
		"ops-triage",
		"ops-repair",
		"release-steward",
		"spec-steward",
		"planner-steward",
	}
	for _, sw := range canonicalStewards {
		if !covered["workflows"][sw] {
			t.Errorf("canonical steward workflow %q missing from e2e/flows.yaml covers.workflows", sw)
		}
	}

	// 3. All 3 ao-control roles MUST appear in covers.roles.
	for _, role := range []string{"control", "egress", "acp"} {
		if !covered["roles"][role] {
			t.Errorf("ao-control role %q missing from e2e/flows.yaml covers.roles", role)
		}
	}

	// 4. Every preset in pkg/workclass/presets/*.json MUST appear in covers.workclasses.
	presetGlob := filepath.Join(root, "pkg", "workclass", "presets", "*.json")
	presetFiles, err := filepath.Glob(presetGlob)
	if err != nil {
		t.Fatalf("glob workclass presets: %v", err)
	}
	if len(presetFiles) == 0 {
		t.Fatalf("no workclass presets found at %s", presetGlob)
	}
	for _, pf := range presetFiles {
		raw, rerr := os.ReadFile(pf)
		if rerr != nil {
			t.Fatalf("read preset %s: %v", pf, rerr)
		}
		var doc struct {
			ID string `json:"id"`
		}
		if jerr := json.Unmarshal(raw, &doc); jerr != nil {
			t.Fatalf("decode preset %s: %v", pf, jerr)
		}
		if doc.ID == "" {
			t.Fatalf("preset %s missing id", pf)
		}
		if !covered["workclasses"][doc.ID] {
			t.Errorf("workclass preset %q (%s) missing from e2e/flows.yaml covers.workclasses", doc.ID, filepath.Base(pf))
		}
	}

	// 5. Verify local ratchet math: all behavioral_e2e passing meets ratchet.local,
	//    while uncovered/structural_only stay at 0 and dropping 1 behavioral flow trips ratchet!
	allPass := map[string]ProbeOutcome{}
	behavioralCount := 0
	uncoveredCount := 0
	for _, f := range reg.Flows {
		switch f.Tier {
		case TierBehavioralE2E:
			behavioralCount++
			allPass[f.Probe] = ProbeOutcome{Probe: f.Probe, FlowID: f.ID, Status: OutcomePass}
		case TierStructuralOnly, TierUncovered:
			uncoveredCount++
		}
	}
	if uncoveredCount == 0 {
		t.Fatalf("expected at least one honest uncovered/structural_only flow in e2e/flows.yaml")
	}

	repAll, err := EvaluateCoverage(reg, "local", allPass, true)
	if err != nil {
		t.Fatalf("EvaluateCoverage(local, allPass): %v", err)
	}
	if repAll.Covered != behavioralCount {
		t.Fatalf("covered=%d, want %d (uncovered/structural must score 0)", repAll.Covered, behavioralCount)
	}
	if !repAll.RatchetPassed {
		t.Fatalf("expected all-pass local coverage %.2f%% to pass ratchet %.2f%%", repAll.CoveragePct, repAll.RatchetFloor)
	}

	// Dropping one behavioral outcome must fail the local ratchet (10/12 = 83.33% < 85.0%).
	delete(allPass, ProbeAuthCLIDeviceLogin)
	repDropped, err := EvaluateCoverage(reg, "local", allPass, true)
	if err != nil {
		t.Fatalf("EvaluateCoverage(local, dropped): %v", err)
	}
	if repDropped.RatchetPassed {
		t.Fatalf("expected missing one behavioral flow (%.2f%%) to fail local ratchet (%.2f%%)", repDropped.CoveragePct, repDropped.RatchetFloor)
	}
}

func TestRunnerOverlayExternalResultsAndAllowExternalProbes(t *testing.T) {
	root := repoRootFromE2ETest(t)
	flowsPath := filepath.Join(root, "e2e", "flows.yaml")
	tmp := t.TempDir()

	overlayPath := filepath.Join(tmp, "downstream-overlay.yaml")
	overlayYAML := `
schema_version: 1
profiles:
  staging:
    capabilities: [k8s-sandbox, custom-mesh]
ratchet:
  staging: 80.0
flows:
  - id: flow.mcp.stdio_dispatch_and_readonly_security
    covers:
      catalogs: [downstream-catalog]
      sandbox_templates: [downstream-template]
      workers: [worker-alpha]
  - id: flow.downstream.mesh_check
    title: Downstream mesh behavioral check
    priority: P0
    tier: behavioral_e2e
    probe: probe.external.mesh_check
    requires: [custom-mesh]
    covers:
      sandbox_templates: [downstream-template]
`
	if err := os.WriteFile(overlayPath, []byte(overlayYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	// Helper to stub all built-in Go probes to PASS so we test Runner orchestration cleanly.
	makeStubbedRunner := func(allowExt bool, extPath string) *Runner {
		r, err := NewRunner(Config{
			Env:                 "staging",
			FlowsPath:           flowsPath,
			Overlays:            []string{overlayPath},
			AuthMode:            "bearer",
			AllowExternalProbes: allowExt,
			ExternalResultsPath: extPath,
			EnforceRatchet:      true,
		})
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		for id := range DefaultProbeRegistry() {
			r.RegisterProbe(id, func(_ context.Context, _ *Runner, _ FlowSpec) (ProbeResult, error) {
				return ProbeResult{Detail: "stub ok"}, nil
			})
		}
		return r
	}

	// 1. Without --allow-external-probes and without --external-results: unregistered overlay probe FAILS closed.
	rFail := makeStubbedRunner(false, "")
	repFail, err := rFail.Run(context.Background())
	if err != nil {
		t.Fatalf("Run(fail-closed): %v", err)
	}
	if repFail.Failed != 1 || repFail.RatchetPassed {
		t.Fatalf("expected 1 failed external probe and RatchetPassed=false, got Failed=%d RatchetPassed=%v", repFail.Failed, repFail.RatchetPassed)
	}

	// 2. With --allow-external-probes (no external results yet): external probe is DEFERRED (0 failed, 0 in numerator).
	rDefer := makeStubbedRunner(true, "")
	repDefer, err := rDefer.Run(context.Background())
	if err != nil {
		t.Fatalf("Run(deferred): %v", err)
	}
	if repDefer.Failed != 0 || repDefer.Deferred != 1 {
		t.Fatalf("expected Failed=0 Deferred=1, got Failed=%d Deferred=%d", repDefer.Failed, repDefer.Deferred)
	}
	if !slices.Contains(repDefer.Gaps, "flow.downstream.mesh_check") {
		t.Fatalf("expected deferred external flow in gaps, got %v", repDefer.Gaps)
	}

	// 3. With --external-results supplying PASS for probe.external.mesh_check: unified coverage passes ratchet!
	extPath := filepath.Join(tmp, "external-results.json")
	extJSON := `{"results":[{"probe":"probe.external.mesh_check","status":"PASS","duration_ms":321,"detail":"mesh verified"}]}`
	if err := os.WriteFile(extPath, []byte(extJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	rMerged := makeStubbedRunner(true, extPath)
	repMerged, err := rMerged.Run(context.Background())
	if err != nil {
		t.Fatalf("Run(merged): %v", err)
	}
	if repMerged.Failed != 0 || repMerged.Deferred != 0 || !repMerged.RatchetPassed {
		t.Fatalf("expected merged run to pass ratchet with 0 failed/deferred, got Failed=%d Deferred=%d Pct=%.2f Floor=%.2f RatchetPassed=%v",
			repMerged.Failed, repMerged.Deferred, repMerged.CoveragePct, repMerged.RatchetFloor, repMerged.RatchetPassed)
	}

	// 4. Verify human-readable report table contains priority summary and flow entries.
	table := FormatReportTable(repMerged)
	if !strings.Contains(table, "Priority Summary:") || !strings.Contains(table, "flow.downstream.mesh_check") {
		t.Fatalf("unexpected FormatReportTable output:\n%s", table)
	}
}
