package openspec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/santhosh-tekuri/jsonschema/v6/kind"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
)

// SchemaDir is the store-relative directory holding planning JSON Schemas.
const SchemaDir = "openspec/schemas/planning"

// SupportedVersion returns the maximum schema_version supported for kind (0 if
// unknown). Newer versions are refused fail-closed.
func SupportedVersion(kind string) int {
	switch kind {
	case "plan":
		return 1
	case "breakdown":
		return 1
	case "plan-graph":
		return 3
	default:
		return 0
	}
}

// SupportedVersions returns a fresh copy of the maximum schema_version
// supported for each planning document kind. Mutating the returned map has no
// effect on pkg/openspec.
func SupportedVersions() map[string]int {
	return map[string]int{
		"plan":       1,
		"breakdown":  1,
		"plan-graph": 3,
	}
}

var requiredSchemas = []string{"plan", "breakdown"}
var optionalSchemas = []string{"plan-graph"}

// Schemas holds compiled Draft 2020-12 JSON Schema validators loaded from a
// spec store.
type Schemas struct {
	validators map[string]*jsonschema.Schema
	versions   map[string]int
}

// LoadSchemas reads and compiles the planning schemas from storeRoot.
// plan.schema.json and breakdown.schema.json are required; plan-graph.schema.json
// is loaded when present. Any schema declaring a newer schema_version than
// SupportedVersion is refused fail-closed.
func LoadSchemas(storeRoot string) (*Schemas, error) {
	root, err := openStoreRoot(storeRoot)
	if err != nil {
		return nil, &LoadError{Message: fmt.Sprintf("%s: open store root", storeRoot), Cause: err}
	}
	defer func() { _ = root.Close() }()

	s := &Schemas{
		validators: make(map[string]*jsonschema.Schema),
		versions:   make(map[string]int),
	}
	loadOne := func(k string, required bool) error {
		rel := SchemaDir + "/" + k + ".schema.json"
		p := filepath.Join(storeRoot, filepath.FromSlash(rel))
		raw, err := readRootFileBounded(root, rel, maxStoreFileBytes)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && !required {
				return nil
			}
			return &LoadError{Message: fmt.Sprintf("%s: planning schema not found", p), Cause: err}
		}
		var meta map[string]any
		if err := json.Unmarshal(raw, &meta); err != nil {
			return &LoadError{Message: fmt.Sprintf("%s: not valid JSON", p), Cause: err}
		}
		declared, ok := schemaConstVersion(meta)
		if !ok {
			return &LoadError{Message: fmt.Sprintf("%s: schema does not declare schema_version as an integer constant", p)}
		}
		supported := SupportedVersion(k)
		if declared > supported {
			return &LoadError{
				Message: fmt.Sprintf("%s: the store's %s schema is version %d, but pkg/openspec supports version %d", p, k, declared, supported),
			}
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			return &LoadError{Message: fmt.Sprintf("%s: invalid JSON schema", p), Cause: err}
		}
		c := jsonschema.NewCompiler()
		url := "file://" + filepath.ToSlash(p)
		if err := c.AddResource(url, doc); err != nil {
			return &LoadError{Message: fmt.Sprintf("%s: add schema resource", p), Cause: err}
		}
		compiled, err := c.Compile(url)
		if err != nil {
			return &LoadError{Message: fmt.Sprintf("%s: compile JSON schema", p), Cause: err}
		}
		s.validators[k] = compiled
		s.versions[k] = declared
		return nil
	}
	for _, k := range requiredSchemas {
		if err := loadOne(k, true); err != nil {
			return nil, err
		}
	}
	for _, k := range optionalSchemas {
		if err := loadOne(k, false); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Has reports whether a compiled schema validator was loaded for k.
func (s *Schemas) Has(k string) bool {
	if s == nil {
		return false
	}
	_, ok := s.validators[k]
	return ok
}

// Version returns the declared schema_version for k, defaulting to
// SupportedVersion(k) when absent.
func (s *Schemas) Version(k string) int {
	if s != nil {
		if v, ok := s.versions[k]; ok {
			return v
		}
	}
	return SupportedVersion(k)
}

// Check validates doc (JSON-normalized Go value) against the schema for k,
// checking schema_version first.
func (s *Schemas) Check(k string, doc any, file, change string) []PlanError {
	m, ok := doc.(map[string]any)
	if !ok || m == nil {
		return []PlanError{newPlanError("schema", "the file must hold a mapping", file, change, "")}
	}
	if verr := checkDocVersion(k, m, file, change); verr != nil {
		return []PlanError{*verr}
	}
	validator, ok := s.validators[k]
	if !ok {
		return nil
	}
	asJSON, err := json.Marshal(doc)
	if err != nil {
		return []PlanError{newPlanError("schema", fmt.Sprintf("marshal document: %v", err), file, change, "")}
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(asJSON))
	if err != nil {
		return []PlanError{newPlanError("schema", fmt.Sprintf("decode JSON instance: %v", err), file, change, "")}
	}
	if err := validator.Validate(inst); err != nil {
		var verr *jsonschema.ValidationError
		if !errors.As(err, &verr) {
			return []PlanError{newPlanError("schema", err.Error(), file, change, "")}
		}
		return validationErrorsToPlanErrors(verr, m, file, change)
	}
	return nil
}

func schemaConstVersion(meta map[string]any) (int, bool) {
	props, ok := meta["properties"].(map[string]any)
	if !ok {
		return 0, false
	}
	sv, ok := props["schema_version"].(map[string]any)
	if !ok {
		return 0, false
	}
	return toExactInt(sv["const"])
}

func checkDocVersion(k string, doc map[string]any, file, change string) *PlanError {
	supported := SupportedVersion(k)
	v, ok := toExactInt(doc["schema_version"])
	if ok && v > supported {
		pe := newPlanError(
			"unsupported_version",
			fmt.Sprintf("schema_version %d is newer than the supported %s version %d", v, k, supported),
			file,
			change,
			"",
		)
		return &pe
	}
	return nil
}

func toExactInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		i := int(n)
		return i, float64(i) == n
	case json.Number:
		i, err := n.Int64()
		return int(i), err == nil
	default:
		return 0, false
	}
}

func validationErrorsToPlanErrors(root *jsonschema.ValidationError, doc map[string]any, file, change string) []PlanError {
	var leaves []*jsonschema.ValidationError
	var collect func(*jsonschema.ValidationError)
	collect = func(e *jsonschema.ValidationError) {
		switch e.ErrorKind.(type) {
		case *kind.Required, *kind.AdditionalProperties:
			leaves = append(leaves, e)
			return
		}
		if len(e.Causes) == 0 {
			leaves = append(leaves, e)
			return
		}
		for _, c := range e.Causes {
			collect(c)
		}
	}
	collect(root)

	sort.Slice(leaves, func(i, j int) bool {
		return strings.Join(leaves[i].InstanceLocation, "\x00") < strings.Join(leaves[j].InstanceLocation, "\x00")
	})

	out := make([]PlanError, 0, len(leaves))
	for _, e := range leaves {
		out = append(out, toPlanError(e, doc, file, change))
	}
	return out
}

func toPlanError(err *jsonschema.ValidationError, doc map[string]any, file, change string) PlanError {
	loc := err.InstanceLocation
	deliverable := ""
	rest := loc

	if len(loc) >= 2 && (loc[0] == "deliverables" || loc[0] == "changes" || loc[0] == "nodes") {
		if idx, convErr := strconv.Atoi(loc[1]); convErr == nil && idx >= 0 {
			if items, ok := doc[loc[0]].([]any); ok && idx < len(items) {
				if item, ok := items[idx].(map[string]any); ok {
					keyName := "id"
					switch loc[0] {
					case "changes":
						keyName = "name"
					case "nodes":
						keyName = "plan_key"
					}
					label, _ := item[keyName].(string)
					switch loc[0] {
					case "deliverables":
						if label != "" {
							deliverable = label
						} else {
							deliverable = fmt.Sprintf("#%d", idx)
						}
					case "changes":
						if label != "" && change == "" {
							change = label
						}
					}
				}
			}
			rest = loc[2:]
		}
	}

	field := strings.Join(rest, ".")
	var msg string
	switch k := err.ErrorKind.(type) {
	case *kind.AdditionalProperties:
		props := slices.Clone(k.Properties)
		sort.Strings(props)
		names := make([]string, len(props))
		for i, p := range props {
			names[i] = joinField(field, p)
		}
		msg = "unknown field " + strings.Join(names, ", ")
	case *kind.Required:
		missing := slices.Clone(k.Missing)
		names := make([]string, len(missing))
		for i, m := range missing {
			names[i] = joinField(field, m)
		}
		msg = "missing field " + strings.Join(names, ", ")
	case *kind.Pattern:
		if len(rest) > 0 && rest[0] == "delivered_by" {
			msg = fmt.Sprintf("delivered_by: '%s' is not a pull request; write owner/repo#number", k.Got)
		} else {
			target := "document"
			if field != "" {
				target = "field " + field
			}
			msg = fmt.Sprintf("%s: %s", target, err.ErrorKind.LocalizedString(message.NewPrinter(language.English)))
		}
	default:
		target := "document"
		if field != "" {
			target = "field " + field
		}
		msg = fmt.Sprintf("%s: %s", target, err.ErrorKind.LocalizedString(message.NewPrinter(language.English)))
	}
	return newPlanError("schema", msg, file, change, deliverable)
}

func joinField(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}
