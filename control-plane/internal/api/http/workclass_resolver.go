package apihttp

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// ValidateWorkClassRecordPolicy validates a DB-backed WorkClassRecord's
// ConfigJSON fail-closed against pkg/workclass.ParseOverlay so malformed
// budgets, invalid gates, bad globs, unknown fields, or mandatory
// protected-path weakenings are rejected before persistence.
func ValidateWorkClassRecordPolicy(name, configJSON string) error {
	cleanName := strings.TrimSpace(name)
	if cleanName == "" {
		return domain.NewError(domain.ErrCodeValidation, "workclass name is required")
	}
	raw := strings.TrimSpace(configJSON)
	if raw == "" || raw == "{}" {
		return nil
	}
	patchBytes, err := normalizeWorkClassPatchJSON(raw)
	if err != nil {
		return err
	}
	basePresets, err := workclass.LoadPresets()
	if err != nil {
		return fmt.Errorf("load base workclass presets: %w", err)
	}
	targetKey := cleanName
	if _, isPreset := basePresets.Get(cleanName); !isPreset {
		// If this is a partial overlay for a custom workclass name (missing
		// full standalone definition fields), validate the patch shape against
		// an embedded preset baseline so every budget/gate/scope/glob invariant
		// is still enforced by pkg/workclass.ParseOverlay fail-closed.
		var obj map[string]any
		if err := json.Unmarshal(patchBytes, &obj); err != nil {
			return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid config_json: %v", err))
		}
		if _, hasAdapter := obj["deliverable_adapter"]; !hasAdapter {
			targetKey = "autonomous-feature"
		}
	}
	return parseSingleWorkClassOverlay(targetKey, patchBytes)
}

func normalizeWorkClassPatchJSON(raw string) ([]byte, error) {
	var obj map[string]any
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid config_json: %v", err))
	}
	if obj == nil {
		return nil, domain.NewError(domain.ErrCodeValidation, "config_json must be a JSON object")
	}
	// Reject explicit attempts to remove mandatory protected paths fail-closed.
	if scopeRaw, ok := obj["scope"].(map[string]any); ok {
		if remRaw, exists := scopeRaw["remove_protected_paths"]; exists && remRaw != nil {
			remSlice, ok := remRaw.([]any)
			if !ok {
				return nil, domain.NewError(domain.ErrCodeValidation, "scope.remove_protected_paths must be an array")
			}
			mandatory := workclass.MandatoryProtectedPaths()
			for _, item := range remSlice {
				s, ok := item.(string)
				if !ok {
					return nil, domain.NewError(domain.ErrCodeValidation, "scope.remove_protected_paths entries must be strings")
				}
				lower := strings.ToLower(strings.TrimSpace(s))
				for _, m := range mandatory {
					ml := strings.ToLower(m)
					if lower == ml || strings.HasPrefix(lower, strings.TrimSuffix(ml, "/**")) {
						return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("cannot weaken mandatory protected path %q", s))
					}
				}
			}
		}
	}
	// Support shorthand {"budget_usd": N} used by lightweight catalog clients by
	// normalizing into canonical {"budget": {"max_usd": N}} while failing closed
	// on negative/non-finite values.
	if rawBudgetUSD, hasShorthand := obj["budget_usd"]; hasShorthand {
		num, ok := rawBudgetUSD.(float64)
		if !ok || math.IsNaN(num) || math.IsInf(num, 0) || num < 0 {
			return nil, domain.NewError(domain.ErrCodeValidation, "budget_usd must be a finite non-negative number")
		}
		delete(obj, "budget_usd")
		budgetObj, _ := obj["budget"].(map[string]any)
		if budgetObj == nil {
			budgetObj = make(map[string]any)
		}
		if _, exists := budgetObj["max_usd"]; !exists {
			budgetObj["max_usd"] = num
		}
		obj["budget"] = budgetObj
	}
	encoded, err := json.Marshal(obj)
	if err != nil {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("marshal normalized config_json: %v", err))
	}
	return encoded, nil
}

func parseSingleWorkClassOverlay(key string, patchBytes []byte) error {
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
	if _, err := workclass.ParseOverlay(encoded); err != nil {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("workclass config_json failed policy validation: %v", err))
	}
	return nil
}

// TenantWorkClassResolver resolves a tenant's effective *workclass.Catalog by
// merging the tenant's enabled DB-backed workclasses onto the base catalog
// fail-closed via pkg/workclass.ParseOverlay.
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
// the base catalog fail-closed. If the tenant has no enabled DB workclasses,
// it returns the base catalog (or embedded presets when base is nil).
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

	// Build a single merged overlay combining base catalog workclasses and the
	// tenant's enabled DB overrides, validated fail-closed via ParseOverlay.
	merged := make(map[string]json.RawMessage, len(records))
	for _, rec := range records {
		raw := strings.TrimSpace(rec.ConfigJSON)
		if raw == "" || raw == "{}" {
			continue
		}
		patchBytes, err := normalizeWorkClassPatchJSON(raw)
		if err != nil {
			return nil, fmt.Errorf("tenant %s workclass %q: %w", tid, rec.Name, err)
		}
		if _, isPreset := baseCat.Get(rec.Name); !isPreset {
			// Skip lightweight non-preset records without deliverable_adapter
			// unless they declare a complete custom WorkClass definition.
			var obj map[string]any
			if err := json.Unmarshal(patchBytes, &obj); err != nil {
				return nil, fmt.Errorf("tenant %s workclass %q: %w", tid, rec.Name, err)
			}
			if _, hasAdapter := obj["deliverable_adapter"]; !hasAdapter {
				continue
			}
		}
		merged[rec.Name] = json.RawMessage(patchBytes)
	}
	if len(merged) == 0 {
		return baseCat, nil
	}
	wrapper := struct {
		Version     string                     `json:"version"`
		WorkClasses map[string]json.RawMessage `json:"workclasses"`
	}{
		Version:     workclass.SchemaVersionV1,
		WorkClasses: merged,
	}
	encoded, err := json.Marshal(wrapper)
	if err != nil {
		return nil, fmt.Errorf("encode tenant %s workclass overlay: %w", tid, err)
	}
	return workclass.ParseOverlay(encoded)
}
