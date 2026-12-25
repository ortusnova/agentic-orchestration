package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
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

	// Preserve ALL base catalog workclasses (including operator -workclass-config
	// custom workclasses, tightened defaults, per-workclass protected_paths,
	// global protected_paths, node, and planning_store) and merge tenant DB
	// workclass patches cleanly on top without allowing tenants to weaken
	// mandatory or base-overlay protected paths or budget ceilings.
	baseGlobalProtected, err := extractBaseGlobalProtectedPaths(baseCat)
	if err != nil {
		return nil, err
	}
	mergedObjs := make(map[string]map[string]any, len(baseCat.IDs())+len(records))
	for _, wc := range baseCat.All() {
		obj, err := workClassToMap(wc)
		if err != nil {
			return nil, fmt.Errorf("encode base workclass %q: %w", wc.ID, err)
		}
		mergedObjs[wc.ID] = obj
	}

	appliedTenantPatch := false
	for _, rec := range records {
		raw := strings.TrimSpace(rec.ConfigJSON)
		if raw == "" || raw == "{}" {
			continue
		}
		patchBytes, err := normalizeWorkClassPatchJSON(raw)
		if err != nil {
			return nil, fmt.Errorf("tenant %s workclass %q: %w", tid, rec.Name, err)
		}
		var patchObj map[string]any
		if err := json.Unmarshal(patchBytes, &patchObj); err != nil {
			return nil, fmt.Errorf("tenant %s workclass %q: %w", tid, rec.Name, err)
		}

		if baseWC, existsInBase := baseCat.Get(rec.Name); existsInBase {
			mergedObj, err := mergeTenantPatchOntoBase(baseWC, mergedObjs[rec.Name], patchObj, baseGlobalProtected)
			if err != nil {
				return nil, fmt.Errorf("tenant %s workclass %q: %w", tid, rec.Name, err)
			}
			mergedObjs[rec.Name] = mergedObj
			appliedTenantPatch = true
			continue
		}

		// Skip lightweight non-preset records without deliverable_adapter
		// unless they declare a complete custom WorkClass definition.
		if _, hasAdapter := patchObj["deliverable_adapter"]; !hasAdapter {
			continue
		}
		if err := rejectWeakeningProtectedPaths(patchObj, baseGlobalProtected); err != nil {
			return nil, fmt.Errorf("tenant %s workclass %q: %w", tid, rec.Name, err)
		}
		mergedObjs[rec.Name] = patchObj
		appliedTenantPatch = true
	}
	if !appliedTenantPatch {
		return baseCat, nil
	}

	mergedRaw := make(map[string]json.RawMessage, len(mergedObjs))
	for id, obj := range mergedObjs {
		b, err := json.Marshal(obj)
		if err != nil {
			return nil, fmt.Errorf("marshal merged workclass %q: %w", id, err)
		}
		mergedRaw[id] = json.RawMessage(b)
	}
	wrapper := struct {
		Version        string                         `json:"version"`
		Node           string                         `json:"node,omitempty"`
		PlanningStore  *workclass.PlanningStoreConfig `json:"planning_store,omitempty"`
		ProtectedPaths []string                       `json:"protected_paths,omitempty"`
		WorkClasses    map[string]json.RawMessage     `json:"workclasses"`
	}{
		Version:        workclass.SchemaVersionV1,
		Node:           baseCat.Node(),
		PlanningStore:  baseCat.PlanningStore(),
		ProtectedPaths: baseGlobalProtected,
		WorkClasses:    mergedRaw,
	}
	encoded, err := json.Marshal(wrapper)
	if err != nil {
		return nil, fmt.Errorf("encode tenant %s workclass overlay: %w", tid, err)
	}
	return workclass.ParseOverlay(encoded)
}

func workClassToMap(wc workclass.WorkClass) (map[string]any, error) {
	raw, err := json.Marshal(wc)
	if err != nil {
		return nil, err
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	return obj, nil
}

// extractBaseGlobalProtectedPaths recovers global protected_paths applied by
// the operator's -workclass-config overlay onto baseCat by taking paths present
// in every WorkClass of baseCat that are not already universal across embedded
// presets or mandatoryProtectedPaths.
func extractBaseGlobalProtectedPaths(baseCat *workclass.Catalog) ([]string, error) {
	allBase := baseCat.All()
	if len(allBase) == 0 {
		return nil, nil
	}
	presets, err := workclass.LoadPresets()
	if err != nil {
		return nil, fmt.Errorf("load base workclass presets: %w", err)
	}
	presetCommon := commonProtectedPaths(presets.All())
	for _, m := range workclass.MandatoryProtectedPaths() {
		presetCommon[strings.ToLower(strings.TrimSpace(m))] = m
	}
	baseCommon := commonProtectedPaths(allBase)
	var extra []string
	for lower, orig := range baseCommon {
		if _, inPreset := presetCommon[lower]; !inPreset {
			extra = append(extra, orig)
		}
	}
	sort.Strings(extra)
	return extra, nil
}

func commonProtectedPaths(classes []workclass.WorkClass) map[string]string {
	if len(classes) == 0 {
		return map[string]string{}
	}
	common := make(map[string]string, len(classes[0].Scope.ProtectedPaths))
	for _, p := range classes[0].Scope.ProtectedPaths {
		k := strings.ToLower(strings.TrimSpace(p))
		if k != "" {
			common[k] = p
		}
	}
	for _, wc := range classes[1:] {
		next := make(map[string]struct{}, len(wc.Scope.ProtectedPaths))
		for _, p := range wc.Scope.ProtectedPaths {
			k := strings.ToLower(strings.TrimSpace(p))
			if k != "" {
				next[k] = struct{}{}
			}
		}
		for k := range common {
			if _, ok := next[k]; !ok {
				delete(common, k)
			}
		}
	}
	return common
}

func mergeTenantPatchOntoBase(
	baseWC workclass.WorkClass,
	baseObj map[string]any,
	patchObj map[string]any,
	baseGlobalProtected []string,
) (map[string]any, error) {
	protectedFloor := unionStringsCaseInsensitive(workclass.MandatoryProtectedPaths(), baseGlobalProtected, baseWC.Scope.ProtectedPaths)
	if err := rejectWeakeningProtectedPaths(patchObj, protectedFloor); err != nil {
		return nil, err
	}
	if err := rejectWeakeningBudgetCeilings(baseWC, patchObj); err != nil {
		return nil, err
	}

	merged := deepCloneMap(baseObj)
	for k, v := range patchObj {
		switch k {
		case "scope":
			patchScope, ok := v.(map[string]any)
			if !ok {
				return nil, domain.NewError(domain.ErrCodeValidation, "scope must be a JSON object")
			}
			baseScope, _ := merged["scope"].(map[string]any)
			if baseScope == nil {
				baseScope = map[string]any{}
			}
			for sk, sv := range patchScope {
				if sk == "protected_paths" || sk == "add_protected_paths" || sk == "remove_protected_paths" {
					continue
				}
				baseScope[sk] = sv
			}
			// Always retain baseWC + baseGlobal + mandatory protected paths (union only, never drop).
			combined := slices.Clone(protectedFloor)
			if rawPP, exists := patchScope["protected_paths"]; exists && rawPP != nil {
				pp, err := stringSliceFromAny(rawPP, "scope.protected_paths")
				if err != nil {
					return nil, err
				}
				combined = unionStringsCaseInsensitive(combined, pp)
			}
			if rawAdd, exists := patchScope["add_protected_paths"]; exists && rawAdd != nil {
				add, err := stringSliceFromAny(rawAdd, "scope.add_protected_paths")
				if err != nil {
					return nil, err
				}
				combined = unionStringsCaseInsensitive(combined, add)
			}
			baseScope["protected_paths"] = combined
			delete(baseScope, "add_protected_paths")
			delete(baseScope, "remove_protected_paths")
			merged["scope"] = baseScope
		case "gates", "verification_bar", "budget", "escalation":
			patchSub, ok := v.(map[string]any)
			if !ok {
				return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("%s must be a JSON object", k))
			}
			baseSub, _ := merged[k].(map[string]any)
			if baseSub == nil {
				baseSub = map[string]any{}
			}
			maps.Copy(baseSub, patchSub)
			merged[k] = baseSub
		default:
			merged[k] = v
		}
	}
	return merged, nil
}

func rejectWeakeningProtectedPaths(patchObj map[string]any, floor []string) error {
	scopeRaw, exists := patchObj["scope"]
	if !exists || scopeRaw == nil {
		return nil
	}
	scopeMap, ok := scopeRaw.(map[string]any)
	if !ok {
		return domain.NewError(domain.ErrCodeValidation, "scope must be a JSON object")
	}
	remRaw, hasRem := scopeMap["remove_protected_paths"]
	if !hasRem || remRaw == nil {
		return nil
	}
	remList, err := stringSliceFromAny(remRaw, "scope.remove_protected_paths")
	if err != nil {
		return err
	}
	floorSet := make(map[string]struct{}, len(floor))
	for _, p := range floor {
		floorSet[strings.ToLower(strings.TrimSpace(p))] = struct{}{}
	}
	for _, rem := range remList {
		lower := strings.ToLower(strings.TrimSpace(rem))
		if _, protected := floorSet[lower]; protected {
			return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("cannot remove base or mandatory protected_paths pattern %q", rem))
		}
		for basePat := range floorSet {
			if strings.HasPrefix(lower, strings.TrimSuffix(basePat, "/**")) {
				return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("cannot weaken base or mandatory protected_paths pattern %q", rem))
			}
		}
	}
	return nil
}

func rejectWeakeningBudgetCeilings(baseWC workclass.WorkClass, patchObj map[string]any) error {
	budgetRaw, exists := patchObj["budget"]
	if !exists || budgetRaw == nil {
		return nil
	}
	encoded, err := json.Marshal(budgetRaw)
	if err != nil {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid budget: %v", err))
	}
	var bp struct {
		MaxUSD        *float64            `json:"max_usd,omitempty"`
		MaxWallClock  *workclass.Duration `json:"max_wall_clock,omitempty"`
		MaxRetries    *int                `json:"max_retries,omitempty"`
		MaxOpenPRs    *int                `json:"max_open_prs,omitempty"`
		MaxSpawnDepth *int                `json:"max_spawn_depth,omitempty"`
		Concurrency   *int                `json:"concurrency,omitempty"`
	}
	dec := json.NewDecoder(bytes.NewReader(encoded))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&bp); err != nil {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid budget patch: %v", err))
	}
	if bp.MaxUSD != nil && baseWC.Budget.MaxUSD > 0 && *bp.MaxUSD > baseWC.Budget.MaxUSD {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("budget.max_usd %g exceeds base ceiling %g", *bp.MaxUSD, baseWC.Budget.MaxUSD))
	}
	if bp.MaxWallClock != nil && baseWC.Budget.MaxWallClock > 0 && *bp.MaxWallClock > baseWC.Budget.MaxWallClock {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("budget.max_wall_clock %s exceeds base ceiling %s", bp.MaxWallClock.Duration(), baseWC.Budget.MaxWallClock.Duration()))
	}
	if bp.MaxRetries != nil && baseWC.Budget.MaxRetries > 0 && *bp.MaxRetries > baseWC.Budget.MaxRetries {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("budget.max_retries %d exceeds base ceiling %d", *bp.MaxRetries, baseWC.Budget.MaxRetries))
	}
	if bp.MaxOpenPRs != nil && baseWC.Budget.MaxOpenPRs > 0 && *bp.MaxOpenPRs > baseWC.Budget.MaxOpenPRs {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("budget.max_open_prs %d exceeds base ceiling %d", *bp.MaxOpenPRs, baseWC.Budget.MaxOpenPRs))
	}
	if bp.MaxSpawnDepth != nil && baseWC.Budget.MaxSpawnDepth > 0 && *bp.MaxSpawnDepth > baseWC.Budget.MaxSpawnDepth {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("budget.max_spawn_depth %d exceeds base ceiling %d", *bp.MaxSpawnDepth, baseWC.Budget.MaxSpawnDepth))
	}
	if bp.Concurrency != nil && baseWC.Budget.Concurrency > 0 && *bp.Concurrency > baseWC.Budget.Concurrency {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("budget.concurrency %d exceeds base ceiling %d", *bp.Concurrency, baseWC.Budget.Concurrency))
	}
	return nil
}

func stringSliceFromAny(v any, label string) ([]string, error) {
	items, ok := v.([]any)
	if !ok {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("%s must be an array", label))
	}
	out := make([]string, 0, len(items))
	for _, it := range items {
		s, ok := it.(string)
		if !ok {
			return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("%s entries must be strings", label))
		}
		out = append(out, s)
	}
	return out, nil
}

func unionStringsCaseInsensitive(lists ...[]string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, list := range lists {
		for _, item := range list {
			trimmed := strings.TrimSpace(item)
			if trimmed == "" {
				continue
			}
			lower := strings.ToLower(trimmed)
			if _, dup := seen[lower]; dup {
				continue
			}
			seen[lower] = struct{}{}
			out = append(out, trimmed)
		}
	}
	return out
}

func deepCloneMap(src map[string]any) map[string]any {
	raw, err := json.Marshal(src)
	if err != nil {
		return maps.Clone(src)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return maps.Clone(src)
	}
	return out
}
