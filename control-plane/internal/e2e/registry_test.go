package e2e

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestParseAndEvaluateNonGamingScoring(t *testing.T) {
	baseYAML := `
schema_version: 1
profiles:
  default:
    capabilities: [oidc, k8s-sandbox]
  minimal:
    capabilities: []
ratchet:
  default: 60.0
  minimal: 50.0
flows:
  - id: flow.p0.behav
    title: Behavioral P0 flow
    priority: P0
    tier: behavioral_e2e
    probe: probe.p0.behav
    requires: [oidc]
    covers:
      roles: [control]
  - id: flow.p1.struct
    title: Structural-only P1 flow
    priority: P1
    tier: structural_only
    requires: []
    covers:
      roles: [egress]
  - id: flow.p2.uncovered
    title: Uncovered P2 flow
    priority: P2
    tier: uncovered
    requires: []
    covers:
      roles: [acp]
  - id: flow.p1.always
    title: Behavioral always-on flow
    priority: P1
    tier: behavioral_e2e
    probe: probe.p1.always
    requires: []
    covers:
      roles: [control]
`
	reg, err := ParseRegistry([]byte(baseYAML))
	if err != nil {
		t.Fatalf("ParseRegistry: %v", err)
	}

	// Pass both behavioral probes; structural_only and uncovered MUST score 0!
	outcomes := map[string]ProbeOutcome{
		"probe.p0.behav":  {Probe: "probe.p0.behav", Status: OutcomePass, DurationMS: 42},
		"probe.p1.always": {Probe: "probe.p1.always", Status: OutcomePass, DurationMS: 18},
		// Even if a rogue outcome claims a structural_only flow passed, it MUST still score 0.
		"flow.p1.struct": {FlowID: "flow.p1.struct", Status: OutcomePass, DurationMS: 1},
	}

	rep, err := EvaluateCoverage(reg, "default", outcomes, true)
	if err != nil {
		t.Fatalf("EvaluateCoverage(default): %v", err)
	}
	if rep.Applicable != 4 || rep.Covered != 2 {
		t.Fatalf("default applicable=%d covered=%d, want 4 and 2", rep.Applicable, rep.Covered)
	}
	if rep.CoveragePct != 50.0 {
		t.Fatalf("default coverage_pct=%v, want 50.0", rep.CoveragePct)
	}
	if rep.RatchetPassed {
		t.Fatalf("expected ratchet to fail (50.0 < 60.0)")
	}
	if !slices.Contains(rep.Gaps, "flow.p1.struct") || !slices.Contains(rep.Gaps, "flow.p2.uncovered") {
		t.Fatalf("expected structural_only and uncovered in gaps, got %v", rep.Gaps)
	}

	// On minimal profile (capabilities: []), flow.p0.behav is not_applicable, denominator = 3.
	repMin, err := EvaluateCoverage(reg, "minimal", outcomes, true)
	if err != nil {
		t.Fatalf("EvaluateCoverage(minimal): %v", err)
	}
	if repMin.Applicable != 3 || repMin.NotApplicable != 1 || repMin.Covered != 1 {
		t.Fatalf("minimal applicable=%d not_applicable=%d covered=%d, want 3/1/1", repMin.Applicable, repMin.NotApplicable, repMin.Covered)
	}

	// Any FAIL probe MUST fail ratchet even if coverage >= floor.
	outcomes["probe.p0.behav"] = ProbeOutcome{Probe: "probe.p0.behav", Status: OutcomeFail, Error: "boom"}
	reg.Ratchet["default"] = 10.0
	repFail, err := EvaluateCoverage(reg, "default", outcomes, true)
	if err != nil {
		t.Fatalf("EvaluateCoverage(fail): %v", err)
	}
	if repFail.Failed != 1 || repFail.RatchetPassed {
		t.Fatalf("expected Failed=1 and RatchetPassed=false, got Failed=%d RatchetPassed=%v", repFail.Failed, repFail.RatchetPassed)
	}
}

func TestOverlaySetUnionAndAntiDowngrade(t *testing.T) {
	baseYAML := `
schema_version: 1
profiles:
  default:
    capabilities: [oidc, k8s-sandbox]
ratchet:
  default: 50.0
flows:
  - id: flow.core.one
    title: Core one
    priority: P0
    tier: behavioral_e2e
    probe: probe.core.one
    requires: [oidc]
    covers:
      roles: [control]
      surfaces: [ao-cli]
  - id: flow.core.gap
    title: Core gap
    priority: P2
    tier: uncovered
    requires: []
    covers:
      workclasses: [arch-boundary]
`
	t.Run("additive covers set-union, new profile, new flow, and tier upgrade succeed", func(t *testing.T) {
		reg, err := ParseRegistry([]byte(baseYAML))
		if err != nil {
			t.Fatalf("ParseRegistry: %v", err)
		}
		overlayYAML := `
schema_version: 1
profiles:
  staging:
    description: Downstream staging profile
    capabilities: [oidc, k8s-sandbox, custom-cap]
ratchet:
  staging: 90.0
flows:
  - id: flow.core.one
    covers:
      roles: [control, egress]
      catalogs: [custom-catalog]
      sandbox_templates: [custom-sandbox]
      workers: [worker-pool-a]
  - id: flow.core.gap
    tier: behavioral_e2e
    probe: probe.external.arch_boundary
  - id: flow.custom.extra
    title: Downstream custom behavioral flow
    priority: P1
    tier: behavioral_e2e
    probe: probe.external.custom
    requires: [custom-cap]
    covers:
      sandbox_templates: [custom-sandbox]
`
		if err := reg.MergeOverlayYAML([]byte(overlayYAML)); err != nil {
			t.Fatalf("MergeOverlayYAML: %v", err)
		}
		if len(reg.Flows) != 3 {
			t.Fatalf("expected 3 merged flows, got %d", len(reg.Flows))
		}
		f0 := reg.Flows[0]
		if !slices.Equal(f0.Covers["roles"], []string{"control", "egress"}) {
			t.Fatalf("roles covers = %v, want [control egress]", f0.Covers["roles"])
		}
		if !slices.Equal(f0.Covers["surfaces"], []string{"ao-cli"}) {
			t.Fatalf("base surfaces overwritten: %v", f0.Covers["surfaces"])
		}
		if !slices.Equal(f0.Covers["catalogs"], []string{"custom-catalog"}) {
			t.Fatalf("catalogs covers = %v", f0.Covers["catalogs"])
		}
		if !slices.Equal(f0.Covers["sandbox_templates"], []string{"custom-sandbox"}) {
			t.Fatalf("sandbox_templates covers = %v", f0.Covers["sandbox_templates"])
		}
		if !slices.Equal(f0.Covers["workers"], []string{"worker-pool-a"}) {
			t.Fatalf("workers covers = %v", f0.Covers["workers"])
		}
		if reg.Flows[1].Tier != TierBehavioralE2E || reg.Flows[1].Probe != "probe.external.arch_boundary" {
			t.Fatalf("expected flow.core.gap upgrade to behavioral_e2e, got %+v", reg.Flows[1])
		}
	})

	t.Run("rejects downgrading behavioral_e2e to structural_only", func(t *testing.T) {
		reg, _ := ParseRegistry([]byte(baseYAML))
		err := reg.MergeOverlayYAML([]byte(`
flows:
  - id: flow.core.one
    tier: structural_only
`))
		if err == nil || !strings.Contains(err.Error(), "anti-downgrade") {
			t.Fatalf("expected anti-downgrade error, got %v", err)
		}
	})

	t.Run("rejects downgrading behavioral_e2e to uncovered", func(t *testing.T) {
		reg, _ := ParseRegistry([]byte(baseYAML))
		err := reg.MergeOverlayYAML([]byte(`
flows:
  - id: flow.core.one
    tier: uncovered
`))
		if err == nil || !strings.Contains(err.Error(), "anti-downgrade") {
			t.Fatalf("expected anti-downgrade error, got %v", err)
		}
	})

	t.Run("rejects deleting base flows via remove_flows or deleted flag", func(t *testing.T) {
		reg, _ := ParseRegistry([]byte(baseYAML))
		if err := reg.MergeOverlayYAML([]byte("remove_flows:\n  - flow.core.one\n")); err == nil {
			t.Fatalf("expected error on remove_flows")
		}
		if err := reg.MergeOverlayYAML([]byte("flows:\n  - id: flow.core.one\n    deleted: true\n")); err == nil {
			t.Fatalf("expected error on deleted: true")
		}
	})

	t.Run("rejects adding extra requires capability gate to hide a base flow", func(t *testing.T) {
		reg, _ := ParseRegistry([]byte(baseYAML))
		err := reg.MergeOverlayYAML([]byte(`
flows:
  - id: flow.core.one
    requires: [nonexistent-cap]
`))
		if err == nil || !strings.Contains(err.Error(), "anti-downgrade") {
			t.Fatalf("expected anti-downgrade error when adding requires to base flow, got %v", err)
		}
	})
}

func TestParseExternalResultsFormats(t *testing.T) {
	t.Run("envelope format", func(t *testing.T) {
		raw := `{"results":[{"probe":"probe.ext.a","status":"PASS","duration_ms":120,"detail":"ok"},{"flow_id":"flow.ext.b","status":"failed","error":"bad"}]}`
		res, err := ParseExternalResults([]byte(raw))
		if err != nil {
			t.Fatalf("ParseExternalResults(envelope): %v", err)
		}
		if res["probe.ext.a"].Status != OutcomePass || !res["probe.ext.a"].External {
			t.Fatalf("unexpected result a: %+v", res["probe.ext.a"])
		}
		if res["flow.ext.b"].Status != OutcomeFail || res["flow.ext.b"].Error != "bad" {
			t.Fatalf("unexpected result b: %+v", res["flow.ext.b"])
		}
	})

	t.Run("array format", func(t *testing.T) {
		raw := `[{"probe":"probe.ext.arr","status":"ok","duration_ms":10}]`
		res, err := ParseExternalResults([]byte(raw))
		if err != nil {
			t.Fatalf("ParseExternalResults(array): %v", err)
		}
		if res["probe.ext.arr"].Status != OutcomePass {
			t.Fatalf("unexpected array result: %+v", res["probe.ext.arr"])
		}
	})

	t.Run("map format", func(t *testing.T) {
		raw := `{"probe.ext.map":{"status":"PASS","detail":"green"}}`
		res, err := ParseExternalResults([]byte(raw))
		if err != nil {
			t.Fatalf("ParseExternalResults(map): %v", err)
		}
		if res["probe.ext.map"].Status != OutcomePass {
			t.Fatalf("unexpected map result: %+v", res["probe.ext.map"])
		}
	})
}

func TestDiscoverFlowsPath(t *testing.T) {
	tmp := t.TempDir()
	flowsFile := filepath.Join(tmp, "e2e", "flows.yaml")
	if err := os.MkdirAll(filepath.Dir(flowsFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(flowsFile, []byte("schema_version: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(tmp, "control-plane", "internal", "e2e")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	found, err := DiscoverFlowsPath("", nested)
	if err != nil {
		t.Fatalf("DiscoverFlowsPath: %v", err)
	}
	if found != flowsFile {
		t.Fatalf("found=%q, want %q", found, flowsFile)
	}
}
