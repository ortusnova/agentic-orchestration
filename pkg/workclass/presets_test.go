package workclass

import (
	"encoding/json"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestLoadPresets(t *testing.T) {
	cat, err := LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets() failed: %v", err)
	}
	if cat.Version() != SchemaVersionV1 {
		t.Fatalf("Version() = %q, want %q", cat.Version(), SchemaVersionV1)
	}
	if cat.Node() != "" {
		t.Fatalf("Node() = %q, want empty for upstream presets", cat.Node())
	}
	if cat.PlanningStore() != nil {
		t.Fatalf("PlanningStore() = %+v, want nil for upstream presets", cat.PlanningStore())
	}

	wantIDs := []string{
		"arch-boundary",
		"arch-proposal",
		"autonomous-feature",
		"ops-repair",
		"ops-triage",
		"planner-steward",
		"release-steward",
		"research-spike",
		"spec-steward",
		"upstream-contribution",
	}
	gotIDs := cat.IDs()
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("IDs() = %v, want %v", gotIDs, wantIDs)
	}
	all := cat.All()
	if len(all) != len(wantIDs) {
		t.Fatalf("len(All()) = %d, want %d", len(all), len(wantIDs))
	}

	// Verify deep-copy isolation: mutating a returned WorkClass must not affect catalog state.
	wc, ok := cat.Get(PresetAutonomousFeature)
	if !ok {
		t.Fatalf("preset %q not found", PresetAutonomousFeature)
	}
	wc.Triggers[0] = TriggerAlert
	wc.Scope.ProtectedPaths = nil
	again, ok := cat.Get(PresetAutonomousFeature)
	if !ok {
		t.Fatalf("preset %q not found on second lookup", PresetAutonomousFeature)
	}
	if again.Triggers[0] == TriggerAlert {
		t.Fatalf("Catalog.Get returned aliased Triggers slice")
	}
	if len(again.Scope.ProtectedPaths) < len(MandatoryProtectedPaths()) {
		t.Fatalf("Catalog.Get returned aliased ProtectedPaths slice")
	}
}

func TestPresetsIncludeMandatoryProtectedPaths(t *testing.T) {
	cat, err := LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets() failed: %v", err)
	}
	mandatory := MandatoryProtectedPaths()
	if len(mandatory) == 0 {
		t.Fatal("MandatoryProtectedPaths() must not be empty")
	}
	security := MandatorySecurityBoundaryPaths()
	for _, want := range []string{
		".github/CODEOWNERS",
		".github/scripts/**",
		"control-plane/internal/api/domain/**",
		"control-plane/internal/api/http/**",
		"control-plane/internal/tokens/**",
		"control-plane/internal/filespolicy/**",
	} {
		if !slices.Contains(security, want) {
			t.Errorf("MandatorySecurityBoundaryPaths() missing required path %q", want)
		}
		if !slices.Contains(mandatory, want) {
			t.Errorf("MandatoryProtectedPaths() missing required path %q", want)
		}
	}
	for _, wc := range cat.All() {
		for _, req := range mandatory {
			if !slices.Contains(wc.Scope.ProtectedPaths, req) {
				t.Errorf("preset %q missing mandatory protected_paths pattern %q", wc.ID, req)
			}
		}
		if err := wc.Validate(); err != nil {
			t.Errorf("preset %q failed Validate(): %v", wc.ID, err)
		}
	}
}

func TestPresetsAndDefaultsContainZeroDeploymentHardcoding(t *testing.T) {
	forbiddenSubstrings := []string{
		"ortus",
		"ortusnova",
		"homelab",
		"tai" + "chi",
		".local",
		"forgejo.",
		"github.com/",
		"http://",
		"https://",
	}
	entries, err := fs.ReadDir(PresetsFS(), "presets")
	if err != nil {
		t.Fatalf("ReadDir presets: %v", err)
	}
	if len(entries) != 10 {
		t.Fatalf("embedded presets count = %d, want 10", len(entries))
	}
	for _, e := range entries {
		raw, err := fs.ReadFile(PresetsFS(), "presets/"+e.Name())
		if err != nil {
			t.Fatalf("ReadFile %s: %v", e.Name(), err)
		}
		lower := strings.ToLower(string(raw))
		for _, bad := range forbiddenSubstrings {
			if strings.Contains(lower, bad) {
				t.Errorf("embedded preset %s contains deployment-specific token %q", e.Name(), bad)
			}
		}
	}

	// Ensure default protected paths contain zero private/personal repo names.
	for _, pat := range DefaultOpsProtectedPaths() {
		lower := strings.ToLower(pat)
		for _, bad := range forbiddenSubstrings {
			if strings.Contains(lower, bad) {
				t.Errorf("DefaultOpsProtectedPaths contains deployment-specific pattern %q (token %q)", pat, bad)
			}
		}
	}
	for _, pat := range MandatoryProtectedPaths() {
		if err := ValidateGlob(pat); err != nil {
			t.Errorf("MandatoryProtectedPaths contains invalid glob %q: %v", pat, err)
		}
	}
	for _, pat := range DefaultOpsProtectedPaths() {
		if err := ValidateGlob(pat); err != nil {
			t.Errorf("DefaultOpsProtectedPaths contains invalid glob %q: %v", pat, err)
		}
	}

	cat, err := LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets(): %v", err)
	}
	for _, wc := range cat.All() {
		if len(wc.Scope.Repos) != 0 {
			t.Errorf("upstream preset %q must not hardcode scope.repos (got %v)", wc.ID, wc.Scope.Repos)
		}
		if wc.Escalation.Channel != "" {
			t.Errorf("upstream preset %q must not hardcode escalation.channel (got %q)", wc.ID, wc.Escalation.Channel)
		}
	}
}

func TestHardBlockedSecurityComponentsAndGoalWorkClasses(t *testing.T) {
	comps := HardBlockedSecurityComponents()
	for _, want := range []string{"ao-control", "cp-egress", "nono", "auth", "rbac", "workclass"} {
		if !slices.Contains(comps, want) {
			t.Errorf("HardBlockedSecurityComponents() missing %q", want)
		}
	}

	for _, preset := range BuiltinPresetIDs() {
		if !IsValidGoalWorkClass(preset) {
			t.Errorf("IsValidGoalWorkClass(%q) = false, want true", preset)
		}
	}
	if IsValidGoalWorkClass("yolo-prod-push") {
		t.Error("IsValidGoalWorkClass accepted unknown class")
	}
	auto := DefaultAutonomousGoalWorkClasses()
	if slices.Contains(auto, PresetArchBoundary) || slices.Contains(auto, PresetArchProposal) || slices.Contains(auto, WorkClassProdMutation) {
		t.Errorf("DefaultAutonomousGoalWorkClasses must never include arch-boundary, arch-proposal, or prod-mutation: %v", auto)
	}
}

func TestDurationJSONRoundTrip(t *testing.T) {
	type box struct {
		D Duration `json:"d"`
	}
	in := box{D: Duration(90 * time.Minute)}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var out box
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("Unmarshal(%s): %v", raw, err)
	}
	if out.D != in.D {
		t.Fatalf("roundtrip = %v, want %v", out.D, in.D)
	}

	for _, bad := range []string{`{"d": 1000}`, `{"d": ""}`, `{"d": "not-a-duration"}`} {
		var tmp box
		if err := json.Unmarshal([]byte(bad), &tmp); err == nil {
			t.Errorf("Unmarshal(%s) succeeded, want error", bad)
		}
	}
}
