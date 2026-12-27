package openspec

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"go.yaml.in/yaml/v4"
)

const (
	// PlanFile is the store-relative path to plan.yaml.
	PlanFile = "openspec/plan.yaml"
	// ChangesDir is the store-relative directory containing active changes.
	ChangesDir = "openspec/changes"
	// BreakdownFile is the per-change breakdown filename.
	BreakdownFile = "breakdown.yaml"
)

// ActiveChanges returns sorted active change directory names under
// openspec/changes/, excluding "archive" and hidden dot-directories.
func ActiveChanges(root string) ([]string, error) {
	storeRoot, err := openStoreRoot(root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []string{}, nil
		}
		return nil, err
	}
	defer func() { _ = storeRoot.Close() }()

	dirFile, err := storeRoot.Open(filepath.FromSlash(ChangesDir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []string{}, nil
		}
		return nil, err
	}
	defer func() { _ = dirFile.Close() }()

	entries, err := dirFile.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		name := e.Name()
		if !isActiveChangeName(name) {
			continue
		}
		out = append(out, name)
	}
	sort.Strings(out)
	return out, nil
}

func isActiveChangeName(name string) bool {
	return name != "" && name != "archive" && !strings.HasPrefix(name, ".") && !strings.HasPrefix(name, "archive/")
}

// LoadStore reads openspec/plan.yaml and every active change's breakdown.yaml,
// checking each file against schemas. Only schema-valid documents are attached
// to the returned LoadedStore so downstream checks never inspect malformed data.
func LoadStore(root string, schemas *Schemas) (*LoadedStore, error) {
	if schemas == nil {
		var err error
		schemas, err = LoadSchemas(root)
		if err != nil {
			return nil, err
		}
	}
	changes, err := ActiveChanges(root)
	if err != nil {
		return nil, err
	}
	store := &LoadedStore{
		Root:       root,
		Changes:    changes,
		Breakdowns: make(map[string]*Breakdown),
		Errors:     []PlanError{},
	}

	storeRoot, err := openStoreRoot(root)
	if err != nil {
		return nil, err
	}
	defer func() { _ = storeRoot.Close() }()

	planRaw, err := readRootFileBounded(storeRoot, PlanFile, maxStoreFileBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			store.Errors = append(store.Errors, newPlanError("missing_plan", "the store has no plan file", PlanFile, "", ""))
		} else {
			return nil, err
		}
	} else {
		rawDoc, errs := parseAndCheck(schemas, "plan", planRaw, PlanFile, "")
		store.Errors = append(store.Errors, errs...)
		if rawDoc != nil {
			var plan PlanDoc
			if err := decodeViaJSON(rawDoc, &plan); err != nil {
				store.Errors = append(store.Errors, newPlanError("schema", err.Error(), PlanFile, "", ""))
			} else {
				if plan.Changes == nil {
					plan.Changes = []PlanChangeEntry{}
				}
				for i := range plan.Changes {
					if plan.Changes[i].DependsOn == nil {
						plan.Changes[i].DependsOn = []string{}
					}
				}
				store.Plan = &plan
				store.PlanRaw = planRaw
			}
		}
	}

	for _, change := range store.Changes {
		rel := ChangesDir + "/" + change + "/" + BreakdownFile
		raw, err := readRootFileBounded(storeRoot, rel, maxStoreFileBytes)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		rawDoc, errs := parseAndCheck(schemas, "breakdown", raw, rel, change)
		store.Errors = append(store.Errors, errs...)
		if rawDoc == nil {
			continue
		}
		var doc BreakdownDoc
		if err := decodeViaJSON(rawDoc, &doc); err != nil {
			store.Errors = append(store.Errors, newPlanError("schema", err.Error(), rel, change, ""))
			continue
		}
		if doc.Deliverables == nil {
			doc.Deliverables = []Deliverable{}
		}
		for i := range doc.Deliverables {
			if doc.Deliverables[i].DependsOn == nil {
				doc.Deliverables[i].DependsOn = []string{}
			}
			if doc.Deliverables[i].Covers == nil {
				doc.Deliverables[i].Covers = []string{}
			}
			if doc.Deliverables[i].AcceptanceCriteria == nil {
				doc.Deliverables[i].AcceptanceCriteria = []string{}
			}
		}
		rawDelivs := extractRawDeliverables(rawDoc)
		store.Breakdowns[change] = &Breakdown{
			Change:          change,
			File:            rel,
			Raw:             raw,
			Doc:             doc,
			RawDoc:          rawDoc,
			RawDeliverables: rawDelivs,
		}
	}

	return store, nil
}

func parseAndCheck(schemas *Schemas, k string, raw []byte, file, change string) (map[string]any, []PlanError) {
	normalized, err := unmarshalStrictYAML(raw)
	if err != nil {
		return nil, []PlanError{newPlanError("yaml", fmt.Sprintf("not valid YAML: %v", err), file, change, "")}
	}
	errs := schemas.Check(k, normalized, file, change)
	if len(errs) > 0 {
		return nil, errs
	}
	m, ok := normalized.(map[string]any)
	if !ok {
		return nil, []PlanError{newPlanError("schema", "the file must hold a mapping", file, change, "")}
	}
	return m, nil
}

// unmarshalStrictYAML parses YAML into a normalized Go value while rejecting
// duplicate mapping keys anywhere in the document tree fail-closed.
func unmarshalStrictYAML(raw []byte) (any, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(raw, &root); err != nil {
		return nil, err
	}
	if err := checkDuplicateYAMLKeys(&root, ""); err != nil {
		return nil, err
	}
	var parsed any
	if err := root.Decode(&parsed); err != nil {
		return nil, err
	}
	return normalizeYAML(parsed), nil
}

func checkDuplicateYAMLKeys(node *yaml.Node, path string) error {
	if node == nil {
		return nil
	}
	switch node.Kind {
	case yaml.DocumentNode:
		for _, child := range node.Content {
			if err := checkDuplicateYAMLKeys(child, path); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		seen := make(map[string]struct{}, len(node.Content)/2)
		for i := 0; i+1 < len(node.Content); i += 2 {
			keyNode := node.Content[i]
			valNode := node.Content[i+1]
			var keyVal any
			if err := keyNode.Decode(&keyVal); err != nil {
				return fmt.Errorf("decode mapping key at line %d: %w", keyNode.Line, err)
			}
			k := fmt.Sprint(keyVal)
			if _, dup := seen[k]; dup {
				loc := "document root"
				if path != "" {
					loc = path
				}
				return fmt.Errorf("duplicate mapping key %q in %s (line %d)", k, loc, keyNode.Line)
			}
			seen[k] = struct{}{}
			if err := checkDuplicateYAMLKeys(valNode, joinField(path, k)); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		for i, child := range node.Content {
			childPath := fmt.Sprintf("%s[%d]", path, i)
			if err := checkDuplicateYAMLKeys(child, childPath); err != nil {
				return err
			}
		}
	case yaml.ScalarNode, yaml.AliasNode, yaml.StreamNode:
		// Scalars, aliases, and stream markers cannot carry duplicate mapping keys.
	default:
	}
	return nil
}

// normalizeYAML converts any map[any]any produced by YAML decoding into
// JSON-compatible map[string]any recursively.
func normalizeYAML(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeYAML(val)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[fmt.Sprint(k)] = normalizeYAML(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = normalizeYAML(val)
		}
		return out
	default:
		return v
	}
}

func decodeViaJSON(src any, dst any) error {
	b, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func extractRawDeliverables(rawDoc map[string]any) []map[string]any {
	list, _ := rawDoc["deliverables"].([]any)
	out := make([]map[string]any, len(list))
	for i, item := range list {
		if m, ok := item.(map[string]any); ok {
			out[i] = m
		}
	}
	return out
}
