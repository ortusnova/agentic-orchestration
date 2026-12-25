package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// ValidateWorkClassRecordPolicy validates a DB-backed WorkClassRecord's name
// and ConfigJSON fail-closed against base (falling back to embedded upstream
// presets when base is nil) via pkg/workclass.MergeOverlay so invalid slugs,
// duplicate JSON keys, malformed budgets, gate/verification/repo weakenings,
// out-of-order lifecycles, bad globs, unknown fields, and base/mandatory
// protected-path weakenings are rejected before persistence.
func ValidateWorkClassRecordPolicy(base *workclass.Catalog, name, configJSON string) error {
	cleanName := strings.TrimSpace(name)
	if cleanName == "" {
		return domain.NewError(domain.ErrCodeValidation, "workclass name is required")
	}
	if !workclass.IsValidID(cleanName) {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("workclass name %q is invalid: must match lowercase slug pattern", cleanName))
	}
	raw := strings.TrimSpace(configJSON)
	if raw == "" || raw == "{}" {
		return nil
	}
	patchBytes, err := normalizeWorkClassPatchJSON(raw)
	if err != nil {
		return err
	}
	baseCat := base
	if baseCat == nil {
		baseCat, err = workclass.LoadPresets()
		if err != nil {
			return fmt.Errorf("load base workclass presets: %w", err)
		}
	}
	targetKey := cleanName
	useStrictBase := true
	if _, existsInBase := baseCat.Get(cleanName); !existsInBase {
		// If this is a partial overlay for a custom workclass name (missing
		// full standalone definition fields), validate the patch shape against
		// an embedded preset baseline via ParseOverlay so every budget/gate/
		// lifecycle/scope/glob and mandatory protected-path invariant is
		// enforced fail-closed without imposing preset budget ceilings onto a
		// custom record name.
		hasAdapter, err := jsonObjectHasTopLevelKey(patchBytes, "deliverable_adapter")
		if err != nil {
			return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid config_json: %v", err))
		}
		if !hasAdapter {
			targetKey = workclass.PresetAutonomousFeature
			useStrictBase = false
		}
	}
	return validateSingleWorkClassOverlay(baseCat, targetKey, patchBytes, useStrictBase)
}

// normalizeWorkClassPatchJSON validates raw as a strict JSON object with zero
// duplicate keys (case-insensitively) at every nesting level. When the
// shorthand top-level key "budget_usd" is absent, the exact original raw bytes
// are returned untouched (zero lossy map re-marshaling). When "budget_usd" is
// present, malformed non-object "budget" values and conflicting "budget_usd" vs
// "budget.max_usd" keys are rejected fail-closed before rewriting into
// canonical {"budget": {"max_usd": N}}.
func normalizeWorkClassPatchJSON(raw string) ([]byte, error) {
	rawBytes := []byte(raw)
	if err := validateStrictJSONObjectNoDuplicateKeys(rawBytes); err != nil {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid config_json: %v", err))
	}

	hasBudgetUSD, err := jsonObjectHasTopLevelKey(rawBytes, "budget_usd")
	if err != nil {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid config_json: %v", err))
	}
	if !hasBudgetUSD {
		return rawBytes, nil
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(rawBytes, &obj); err != nil {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid config_json: %v", err))
	}

	var budgetUSDKey string
	var budgetKey string
	for k := range obj {
		switch strings.ToLower(k) {
		case "budget_usd":
			budgetUSDKey = k
		case "budget":
			budgetKey = k
		}
	}

	var num float64
	if err := json.Unmarshal(obj[budgetUSDKey], &num); err != nil || math.IsNaN(num) || math.IsInf(num, 0) || num < 0 {
		return nil, domain.NewError(domain.ErrCodeValidation, "budget_usd must be a finite non-negative number")
	}
	delete(obj, budgetUSDKey)

	budgetObj := make(map[string]json.RawMessage)
	if budgetKey != "" {
		budgetRaw := obj[budgetKey]
		if err := validateStrictJSONObjectNoDuplicateKeys(budgetRaw); err != nil {
			return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("budget must be a JSON object: %v", err))
		}
		if err := json.Unmarshal(budgetRaw, &budgetObj); err != nil {
			return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("budget must be a JSON object: %v", err))
		}
		for bk := range budgetObj {
			if strings.EqualFold(bk, "max_usd") {
				return nil, domain.NewError(domain.ErrCodeValidation, "conflicting budget_usd and budget.max_usd fields")
			}
		}
		delete(obj, budgetKey)
	}
	encodedNum, err := json.Marshal(num)
	if err != nil {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("encode budget_usd: %v", err))
	}
	budgetObj["max_usd"] = encodedNum
	encodedBudget, err := json.Marshal(budgetObj)
	if err != nil {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("encode normalized budget: %v", err))
	}
	obj["budget"] = encodedBudget

	encoded, err := json.Marshal(obj)
	if err != nil {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("marshal normalized config_json: %v", err))
	}
	return encoded, nil
}

// validateStrictJSONObjectNoDuplicateKeys verifies raw is a single JSON object
// (no trailing data) with zero duplicate keys (case-insensitively) at any depth.
func validateStrictJSONObjectNoDuplicateKeys(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return errors.New("must be a JSON object")
	}
	if err := checkNoDuplicateJSONTokens(dec, delim, ""); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing data after JSON object")
	}
	return nil
}

func checkNoDuplicateJSONTokens(dec *json.Decoder, delim json.Delim, pathPrefix string) error {
	switch delim {
	case '{':
		seen := make(map[string]bool)
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := keyTok.(string)
			if !ok {
				return errors.New("expected string object key")
			}
			norm := strings.ToLower(key)
			if seen[norm] {
				loc := "root"
				if pathPrefix != "" {
					loc = pathPrefix
				}
				return fmt.Errorf("duplicate key %q in %s", key, loc)
			}
			seen[norm] = true
			valTok, err := dec.Token()
			if err != nil {
				return err
			}
			if childDelim, isDelim := valTok.(json.Delim); isDelim {
				childPath := key
				if pathPrefix != "" {
					childPath = pathPrefix + "." + key
				}
				if err := checkNoDuplicateJSONTokens(dec, childDelim, childPath); err != nil {
					return err
				}
			}
		}
		if _, err := dec.Token(); err != nil {
			return err
		}
	case '[':
		idx := 0
		for dec.More() {
			valTok, err := dec.Token()
			if err != nil {
				return err
			}
			if childDelim, isDelim := valTok.(json.Delim); isDelim {
				childPath := fmt.Sprintf("%s[%d]", pathPrefix, idx)
				if err := checkNoDuplicateJSONTokens(dec, childDelim, childPath); err != nil {
					return err
				}
			}
			idx++
		}
		if _, err := dec.Token(); err != nil {
			return err
		}
	}
	return nil
}

func jsonObjectHasTopLevelKey(raw []byte, wantKey string) (bool, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return false, err
	}
	for k := range obj {
		if strings.EqualFold(k, wantKey) {
			return true, nil
		}
	}
	return false, nil
}

func validateSingleWorkClassOverlay(base *workclass.Catalog, key string, patchBytes []byte, strictBase bool) error {
	wrapper := struct {
		Version     string                     `json:"version"`
		WorkClasses map[string]json.RawMessage `json:"workclasses"`
	}{
		Version: workclass.SchemaVersionV1,
		WorkClasses: map[string]json.RawMessage{
			key: json.RawMessage(patchBytes),
		},
	}
	encoded, err := json.Marshal(wrapper)
	if err != nil {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("encode workclass overlay: %v", err))
	}
	if strictBase {
		if _, err := workclass.MergeOverlay(base, encoded); err != nil {
			return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("workclass config_json failed policy validation: %v", err))
		}
		return nil
	}
	if _, err := workclass.ParseOverlay(encoded); err != nil {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("workclass config_json failed policy validation: %v", err))
	}
	return nil
}

// TenantWorkClassResolver resolves a tenant's effective *workclass.Catalog by
// layering the tenant's enabled DB-backed workclasses onto the operator's base
// catalog fail-closed via the single canonical workclass.MergeOverlay choke point.
type TenantWorkClassResolver struct {
	store store.TenantTxRunner
	base  *workclass.Catalog
}

// NewTenantWorkClassResolver creates a tenant-aware WorkClass catalog resolver.
func NewTenantWorkClassResolver(st store.TenantTxRunner, base *workclass.Catalog) *TenantWorkClassResolver {
	return &TenantWorkClassResolver{
		store: st,
		base:  base,
	}
}

// ResolveCatalog loads tenantID's enabled DB workclasses and overlays them onto
// the base catalog fail-closed via workclass.MergeOverlay. If the tenant has no
// enabled DB workclasses, it returns the base catalog (or embedded presets when
// base is nil).
func (r *TenantWorkClassResolver) ResolveCatalog(ctx context.Context, tenantID domain.TenantID) (*workclass.Catalog, error) {
	baseCat := r.base
	if baseCat == nil {
		var err error
		baseCat, err = workclass.LoadPresets()
		if err != nil {
			return nil, err
		}
	}
	if r == nil || r.store == nil {
		return baseCat, nil
	}
	tid := tenantID.Normalized()
	if err := tid.Validate(); err != nil {
		return nil, err
	}
	var records []domain.WorkClassRecord
	if err := r.store.Read(ctx, tid, func(repos store.Repos) error {
		var listErr error
		records, listErr = repos.Catalog.ListWorkClasses(ctx, store.WorkClassFilter{EnabledOnly: true, Limit: 500})
		return listErr
	}); err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return baseCat, nil
	}

	patches := make(map[string]json.RawMessage, len(records))
	for _, rec := range records {
		raw := strings.TrimSpace(rec.ConfigJSON)
		if raw == "" || raw == "{}" {
			continue
		}
		patchBytes, err := normalizeWorkClassPatchJSON(raw)
		if err != nil {
			return nil, fmt.Errorf("tenant %s workclass %q: %w", tid, rec.Name, err)
		}
		if _, existsInBase := baseCat.Get(rec.Name); !existsInBase {
			// Skip lightweight non-base records without deliverable_adapter
			// unless they declare a complete custom WorkClass definition.
			hasAdapter, err := jsonObjectHasTopLevelKey(patchBytes, "deliverable_adapter")
			if err != nil {
				return nil, fmt.Errorf("tenant %s workclass %q: %w", tid, rec.Name, err)
			}
			if !hasAdapter {
				continue
			}
		}
		patches[rec.Name] = json.RawMessage(patchBytes)
	}
	if len(patches) == 0 {
		return baseCat, nil
	}

	wrapper := struct {
		Version     string                     `json:"version"`
		WorkClasses map[string]json.RawMessage `json:"workclasses"`
	}{
		Version:     workclass.SchemaVersionV1,
		WorkClasses: patches,
	}
	encoded, err := json.Marshal(wrapper)
	if err != nil {
		return nil, fmt.Errorf("encode tenant %s workclass overlay: %w", tid, err)
	}
	resolved, err := workclass.MergeOverlay(baseCat, encoded)
	if err != nil {
		return nil, fmt.Errorf("tenant %s workclass overlay: %w", tid, err)
	}
	return resolved, nil
}
