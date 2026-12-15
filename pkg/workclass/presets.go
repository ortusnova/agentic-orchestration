package workclass

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"slices"
	"strings"
)

//go:embed presets/*.json
var embeddedPresetsFS embed.FS

// PresetsFS returns the read-only embedded filesystem containing the generic
// upstream default WorkClass preset definitions.
func PresetsFS() fs.FS {
	return embeddedPresetsFS
}

// BuiltinPresetIDs returns the canonical sorted list of embedded upstream
// default WorkClass preset IDs.
func BuiltinPresetIDs() []string {
	return []string{
		PresetArchBoundary,
		PresetArchProposal,
		PresetAutonomousFeature,
		PresetOpsRepair,
		PresetOpsTriage,
		PresetPlannerSteward,
		PresetReleaseSteward,
		PresetResearchSpike,
		PresetSpecSteward,
		PresetUpstreamContribution,
	}
}

// LoadPresets parses and validates all embedded generic upstream default
// WorkClass presets from PresetsFS().
func LoadPresets() (*Catalog, error) {
	return loadPresetsFromFS(embeddedPresetsFS)
}

func loadPresetsFromFS(fsys fs.FS) (*Catalog, error) {
	entries, err := fs.ReadDir(fsys, "presets")
	if err != nil {
		return nil, fmt.Errorf("workclass presets: read dir: %w", err)
	}
	classes := make(map[string]WorkClass, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		filePath := path.Join("presets", entry.Name())
		raw, err := fs.ReadFile(fsys, filePath)
		if err != nil {
			return nil, fmt.Errorf("workclass presets: read %s: %w", filePath, err)
		}
		wc, err := decodeStrictWorkClass(raw, filePath)
		if err != nil {
			return nil, err
		}
		expectedID := strings.TrimSuffix(entry.Name(), ".json")
		if wc.ID != expectedID {
			return nil, fmt.Errorf("workclass presets: %s declares id %q, want %q", filePath, wc.ID, expectedID)
		}
		wc.Scope.ProtectedPaths = appendUniqueStrings(wc.Scope.ProtectedPaths, mandatoryProtectedPaths)
		if err := wc.Validate(); err != nil {
			return nil, fmt.Errorf("workclass presets: %s: %w", filePath, err)
		}
		if _, dup := classes[wc.ID]; dup {
			return nil, fmt.Errorf("workclass presets: duplicate preset %q", wc.ID)
		}
		classes[wc.ID] = wc
	}
	for _, want := range BuiltinPresetIDs() {
		if _, ok := classes[want]; !ok {
			return nil, fmt.Errorf("workclass presets: missing required upstream preset %q", want)
		}
	}
	if err := validateCatalogCrossRefs(classes); err != nil {
		return nil, err
	}
	return &Catalog{
		version: SchemaVersionV1,
		classes: classes,
	}, nil
}

func decodeStrictWorkClass(raw []byte, label string) (WorkClass, error) {
	if err := requireJSONObjectRoot(raw, label); err != nil {
		return WorkClass{}, err
	}
	if err := rejectDuplicateJSONKeys(raw, label); err != nil {
		return WorkClass{}, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var wc WorkClass
	if err := dec.Decode(&wc); err != nil {
		return WorkClass{}, fmt.Errorf("workclass %s: decode JSON: %w", label, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return WorkClass{}, fmt.Errorf("workclass %s: trailing data after JSON object", label)
	}
	return wc, nil
}

func validateCatalogCrossRefs(classes map[string]WorkClass) error {
	ids := make([]string, 0, len(classes))
	for id := range classes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		wc := classes[id]
		if target := wc.Escalation.TargetWorkClass; target != "" {
			if _, ok := classes[target]; !ok {
				return fmt.Errorf("workclass %q: escalation.target_workclass %q does not exist in catalog", id, target)
			}
		}
	}
	return nil
}
