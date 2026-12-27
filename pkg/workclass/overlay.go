package workclass

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

// SchemaVersionV1 is the current declarative WorkClass overlay schema version.
const SchemaVersionV1 = "v1"

// maxOverlayConfigBytes caps a deployment overlay file size.
const maxOverlayConfigBytes = 1 << 20

// overlayFile is the declarative JSON shape of a node's deployment overlay.
type overlayFile struct {
	Version        string                     `json:"version,omitempty"`
	Node           string                     `json:"node,omitempty"`
	PlanningStore  *planningStorePatch        `json:"planning_store,omitempty"`
	ProtectedPaths []string                   `json:"protected_paths,omitempty"`
	WorkClasses    map[string]*workClassPatch `json:"workclasses,omitempty"`
}

type planningStorePatch struct {
	Repo                 string `json:"repo"`
	Branch               string `json:"branch,omitempty"`
	SpecsPath            string `json:"specs_path,omitempty"`
	RequireSignedCommits *bool  `json:"require_signed_commits,omitempty"`
	AllowedSignersFile   string `json:"allowed_signers_file,omitempty"`
}

type workClassPatch struct {
	ID                 *string               `json:"id,omitempty"`
	Description        *string               `json:"description,omitempty"`
	DeliverableAdapter *DeliverableAdapter   `json:"deliverable_adapter,omitempty"`
	Triggers           *[]Trigger            `json:"triggers,omitempty"`
	Lifecycle          *[]LifecycleStage     `json:"lifecycle,omitempty"`
	Gates              *gatesPatch           `json:"gates,omitempty"`
	VerificationBar    *verificationBarPatch `json:"verification_bar,omitempty"`
	Scope              *scopePatch           `json:"scope,omitempty"`
	Budget             *budgetPatch          `json:"budget,omitempty"`
	Escalation         *escalationPatch      `json:"escalation,omitempty"`
}

type gatesPatch struct {
	PreExecute *GatePolicy `json:"pre_execute,omitempty"`
	Ship       *GatePolicy `json:"ship,omitempty"`
}

type verificationBarPatch struct {
	RequireTests             *bool     `json:"require_tests,omitempty"`
	RequireLint              *bool     `json:"require_lint,omitempty"`
	RequireCI                *bool     `json:"require_ci,omitempty"`
	RequireCriteriaReview    *bool     `json:"require_criteria_review,omitempty"`
	RequireAdversarialReview *bool     `json:"require_adversarial_review,omitempty"`
	AdversarialReviewAlias   *string   `json:"adversarial_review_alias,omitempty"`
	RequireLiveProof         *bool     `json:"require_live_proof,omitempty"`
	RequireDevVMProof        *bool     `json:"require_dev_vm_proof,omitempty"`
	RequiredChecks           *[]string `json:"required_checks,omitempty"`
	MaxReworkAttempts        *int      `json:"max_rework_attempts,omitempty"`
}

type scopePatch struct {
	Repos                *[]string `json:"repos,omitempty"`
	ProtectedPaths       *[]string `json:"protected_paths,omitempty"`
	ProposalPaths        *[]string `json:"proposal_paths,omitempty"`
	AddProtectedPaths    []string  `json:"add_protected_paths,omitempty"`
	RemoveProtectedPaths []string  `json:"remove_protected_paths,omitempty"`
}

type budgetPatch struct {
	MaxUSD        *float64  `json:"max_usd,omitempty"`
	MaxWallClock  *Duration `json:"max_wall_clock,omitempty"`
	MaxRetries    *int      `json:"max_retries,omitempty"`
	MaxOpenPRs    *int      `json:"max_open_prs,omitempty"`
	MaxSpawnDepth *int      `json:"max_spawn_depth,omitempty"`
	Concurrency   *int      `json:"concurrency,omitempty"`
}

type escalationPatch struct {
	OnFailure       *EscalationAction `json:"on_failure,omitempty"`
	OnBudgetExceed  *EscalationAction `json:"on_budget_exceed,omitempty"`
	OnPolicyDenial  *EscalationAction `json:"on_policy_denial,omitempty"`
	Channel         *string           `json:"channel,omitempty"`
	TargetWorkClass *string           `json:"target_workclass,omitempty"`
}

// LoadOverlay loads a node's deployment overlay JSON file and merges it on top
// of the embedded generic upstream presets. When path is empty, LoadOverlay
// returns (nil, nil) so callers with an unset optional flag keep existing
// behavior unchanged.
func LoadOverlay(path string) (*Catalog, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	f, err := os.Open(path) // #nosec G304 -- operator CLI flag specifies config path
	if err != nil {
		return nil, fmt.Errorf("workclass overlay: read %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	if info, statErr := f.Stat(); statErr == nil && !info.IsDir() && info.Size() > maxOverlayConfigBytes {
		return nil, fmt.Errorf("workclass overlay: %s exceeds %d bytes", path, maxOverlayConfigBytes)
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxOverlayConfigBytes+1))
	if err != nil {
		return nil, fmt.Errorf("workclass overlay: read %s: %w", path, err)
	}
	if len(raw) > maxOverlayConfigBytes {
		return nil, fmt.Errorf("workclass overlay: %s exceeds %d bytes", path, maxOverlayConfigBytes)
	}
	return ParseOverlay(raw)
}

// ParseOverlay parses a deployment overlay JSON document, merges it onto the
// embedded upstream presets, unions MandatoryProtectedPaths() fail-closed onto
// every resolved WorkClass, and validates every WorkClass and hard invariant.
func ParseOverlay(raw []byte) (*Catalog, error) {
	base, err := LoadPresets()
	if err != nil {
		return nil, err
	}
	return applyOverlay(base, raw, false)
}

// MergeOverlay layers a tenant overlay JSON document onto an operator's base
// Catalog (e.g. loaded via -workclass-config, or embedded presets when base is
// nil). It strictly preserves base's node, planning_store, custom workclasses,
// global and per-workclass protected_paths, and mandatory protected paths, and
// fails closed if the overlay attempts to weaken base/mandatory protected
// paths, loosen base budget ceilings, or weaken arch-boundary gates.
func MergeOverlay(base *Catalog, raw []byte) (*Catalog, error) {
	if base == nil {
		var err error
		base, err = LoadPresets()
		if err != nil {
			return nil, err
		}
	}
	return applyOverlay(base, raw, true)
}

func decodeOverlayFile(raw []byte) (overlayFile, string, error) {
	if len(raw) > maxOverlayConfigBytes {
		return overlayFile{}, "", fmt.Errorf("workclass overlay: exceeds %d bytes", maxOverlayConfigBytes)
	}
	if err := requireJSONObjectRoot(raw, "overlay"); err != nil {
		return overlayFile{}, "", err
	}
	if err := rejectDuplicateJSONKeys(raw, "overlay"); err != nil {
		return overlayFile{}, "", err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var ov overlayFile
	if err := dec.Decode(&ov); err != nil {
		return overlayFile{}, "", fmt.Errorf("workclass overlay: decode JSON: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return overlayFile{}, "", errors.New("workclass overlay: trailing data after JSON object")
	}

	version := strings.TrimSpace(ov.Version)
	if version == "" {
		version = SchemaVersionV1
	} else if version != SchemaVersionV1 {
		return overlayFile{}, "", fmt.Errorf("workclass overlay: unsupported version %q (want %q)", version, SchemaVersionV1)
	}
	return ov, version, nil
}

func applyOverlay(base *Catalog, raw []byte, strictTenantLayer bool) (*Catalog, error) {
	ov, version, err := decodeOverlayFile(raw)
	if err != nil {
		return nil, err
	}

	node := strings.TrimSpace(ov.Node)
	if node != "" && !slugPattern.MatchString(node) {
		return nil, fmt.Errorf("workclass overlay: invalid node %q: must match %s", ov.Node, slugPattern.String())
	}
	if strictTenantLayer {
		if node != "" && node != base.node {
			return nil, fmt.Errorf("workclass overlay: tenant overlay cannot set or override node (got %q, base %q)", node, base.node)
		}
		node = base.node
	}

	var ps *PlanningStoreConfig
	if ov.PlanningStore != nil {
		if strictTenantLayer {
			return nil, errors.New("workclass overlay: tenant overlay cannot set or override planning_store")
		}
		ps, err = validatePlanningStore(ov.PlanningStore)
		if err != nil {
			return nil, err
		}
	} else if base.planningStore != nil {
		ps = base.PlanningStore()
	}

	for _, pat := range ov.ProtectedPaths {
		if err := ValidateGlob(pat); err != nil {
			return nil, fmt.Errorf("workclass overlay: invalid global protected_paths glob %q: %w", pat, err)
		}
	}
	globalProtected := appendUniqueStrings(base.globalProtectedPaths, ov.ProtectedPaths)

	classes := make(map[string]WorkClass, len(base.classes)+len(ov.WorkClasses))
	for id, wc := range base.classes {
		classes[id] = wc.Clone()
	}

	patchIDs := make([]string, 0, len(ov.WorkClasses))
	for id := range ov.WorkClasses {
		patchIDs = append(patchIDs, id)
	}
	slices.Sort(patchIDs)

	for _, id := range patchIDs {
		if !slugPattern.MatchString(id) {
			return nil, fmt.Errorf("workclass overlay: invalid workclass key %q: must match %s", id, slugPattern.String())
		}
		patch := ov.WorkClasses[id]
		if patch == nil {
			return nil, fmt.Errorf("workclass overlay: workclass %q must be a JSON object, not null", id)
		}
		if patch.ID != nil && *patch.ID != id {
			return nil, fmt.Errorf("workclass overlay: workclass %q declares mismatched id %q", id, *patch.ID)
		}
		wc, exists := classes[id]
		var protectedFloor []string
		if !exists {
			wc = WorkClass{
				ID: id,
				Scope: Scope{
					ProtectedPaths: appendUniqueStrings(mandatoryProtectedPaths, globalProtected),
				},
			}
			if strictTenantLayer {
				protectedFloor = appendUniqueStrings(mandatoryProtectedPaths, globalProtected)
			}
		} else if strictTenantLayer {
			if err := validateTenantBudgetCeilings(wc, patch.Budget); err != nil {
				return nil, err
			}
			if err := validateTenantGateTightening(wc, patch.Gates); err != nil {
				return nil, err
			}
			if err := validateTenantVerificationTightening(wc, patch.VerificationBar); err != nil {
				return nil, err
			}
			if err := validateTenantScopeReposTightening(wc, patch.Scope); err != nil {
				return nil, err
			}
			protectedFloor = appendUniqueStrings(
				appendUniqueStrings(mandatoryProtectedPaths, globalProtected),
				wc.Scope.ProtectedPaths,
			)
		}
		merged, err := applyWorkClassPatch(wc, *patch, protectedFloor)
		if err != nil {
			return nil, err
		}
		classes[id] = merged
	}

	// Apply estate-wide global protected_paths and fail-closed mandatory union
	// to every resolved WorkClass and run full validation in sorted order.
	allIDs := make([]string, 0, len(classes))
	for id := range classes {
		allIDs = append(allIDs, id)
	}
	slices.Sort(allIDs)

	for _, id := range allIDs {
		wc := classes[id]
		wc.Scope.ProtectedPaths = appendUniqueStrings(wc.Scope.ProtectedPaths, mandatoryProtectedPaths)
		if len(globalProtected) > 0 {
			wc.Scope.ProtectedPaths = appendUniqueStrings(wc.Scope.ProtectedPaths, globalProtected)
		}
		if err := wc.Validate(); err != nil {
			return nil, fmt.Errorf("workclass overlay: %w", err)
		}
		classes[id] = wc
	}
	if err := validateCatalogCrossRefs(classes); err != nil {
		return nil, fmt.Errorf("workclass overlay: %w", err)
	}

	return &Catalog{
		version:              version,
		node:                 node,
		planningStore:        ps,
		globalProtectedPaths: slices.Clone(globalProtected),
		classes:              classes,
	}, nil
}

func validateTenantBudgetCeilings(baseWC WorkClass, bp *budgetPatch) error {
	if bp == nil {
		return nil
	}
	if bp.MaxUSD != nil && baseWC.Budget.MaxUSD > 0 && *bp.MaxUSD > baseWC.Budget.MaxUSD {
		return fmt.Errorf("workclass overlay: workclass %q: budget.max_usd %g exceeds base ceiling %g", baseWC.ID, *bp.MaxUSD, baseWC.Budget.MaxUSD)
	}
	if bp.MaxWallClock != nil && baseWC.Budget.MaxWallClock > 0 && *bp.MaxWallClock > baseWC.Budget.MaxWallClock {
		return fmt.Errorf("workclass overlay: workclass %q: budget.max_wall_clock %s exceeds base ceiling %s", baseWC.ID, bp.MaxWallClock.Duration(), baseWC.Budget.MaxWallClock.Duration())
	}
	if bp.MaxRetries != nil && baseWC.Budget.MaxRetries > 0 && *bp.MaxRetries > baseWC.Budget.MaxRetries {
		return fmt.Errorf("workclass overlay: workclass %q: budget.max_retries %d exceeds base ceiling %d", baseWC.ID, *bp.MaxRetries, baseWC.Budget.MaxRetries)
	}
	if bp.MaxOpenPRs != nil && baseWC.Budget.MaxOpenPRs > 0 && *bp.MaxOpenPRs > baseWC.Budget.MaxOpenPRs {
		return fmt.Errorf("workclass overlay: workclass %q: budget.max_open_prs %d exceeds base ceiling %d", baseWC.ID, *bp.MaxOpenPRs, baseWC.Budget.MaxOpenPRs)
	}
	if bp.MaxSpawnDepth != nil && baseWC.Budget.MaxSpawnDepth > 0 && *bp.MaxSpawnDepth > baseWC.Budget.MaxSpawnDepth {
		return fmt.Errorf("workclass overlay: workclass %q: budget.max_spawn_depth %d exceeds base ceiling %d", baseWC.ID, *bp.MaxSpawnDepth, baseWC.Budget.MaxSpawnDepth)
	}
	if bp.Concurrency != nil && baseWC.Budget.Concurrency > 0 && *bp.Concurrency > baseWC.Budget.Concurrency {
		return fmt.Errorf("workclass overlay: workclass %q: budget.concurrency %d exceeds base ceiling %d", baseWC.ID, *bp.Concurrency, baseWC.Budget.Concurrency)
	}
	return nil
}

func preExecuteGateStrictnessRank(g GatePolicy) int {
	switch g {
	case GateAuto:
		return 1
	case GateHumanApproval:
		return 2
	case GateSignedApproval:
		return 3
	case GateDeny:
		return 4
	default:
		return 0
	}
}

func shipGateStrictnessRank(g GatePolicy) int {
	switch g {
	case GateAutoMerge, GateAutoMergeMain:
		return 1
	case GatePRReview:
		return 2
	case GateHumanApproval:
		return 3
	case GateSignedApproval:
		return 4
	case GateReportOnly:
		return 5
	case GateDeny:
		return 6
	default:
		return 0
	}
}

func validateTenantGateTightening(baseWC WorkClass, gp *gatesPatch) error {
	if gp == nil {
		return nil
	}
	if gp.PreExecute != nil {
		if !gp.PreExecute.ValidForPreExecute() {
			return fmt.Errorf("workclass overlay: workclass %q: unknown pre_execute gate %q (want one of %s)",
				baseWC.ID, *gp.PreExecute, joinKinds(KnownPreExecuteGates()))
		}
		if preExecuteGateStrictnessRank(*gp.PreExecute) < preExecuteGateStrictnessRank(baseWC.Gates.PreExecute) {
			return fmt.Errorf("workclass overlay: workclass %q: gates.pre_execute %q weakens base gate %q",
				baseWC.ID, *gp.PreExecute, baseWC.Gates.PreExecute)
		}
	}
	if gp.Ship != nil {
		if !gp.Ship.ValidForShip() {
			return fmt.Errorf("workclass overlay: workclass %q: unknown ship gate %q (want one of %s)",
				baseWC.ID, *gp.Ship, joinKinds(KnownShipGates()))
		}
		if shipGateStrictnessRank(*gp.Ship) < shipGateStrictnessRank(baseWC.Gates.Ship) {
			return fmt.Errorf("workclass overlay: workclass %q: gates.ship %q weakens base gate %q",
				baseWC.ID, *gp.Ship, baseWC.Gates.Ship)
		}
	}
	return nil
}

func validateTenantVerificationTightening(baseWC WorkClass, vp *verificationBarPatch) error {
	if vp == nil {
		return nil
	}
	boolChecks := []struct {
		name    string
		baseVal bool
		patch   *bool
	}{
		{"require_tests", baseWC.VerificationBar.RequireTests, vp.RequireTests},
		{"require_lint", baseWC.VerificationBar.RequireLint, vp.RequireLint},
		{"require_ci", baseWC.VerificationBar.RequireCI, vp.RequireCI},
		{"require_criteria_review", baseWC.VerificationBar.RequireCriteriaReview, vp.RequireCriteriaReview},
		{"require_adversarial_review", baseWC.VerificationBar.RequireAdversarialReview, vp.RequireAdversarialReview},
		{"require_live_proof", baseWC.VerificationBar.RequireLiveProof, vp.RequireLiveProof},
		{"require_dev_vm_proof", baseWC.VerificationBar.RequireDevVMProof, vp.RequireDevVMProof},
	}
	for _, chk := range boolChecks {
		if chk.baseVal && chk.patch != nil && !*chk.patch {
			return fmt.Errorf("workclass overlay: workclass %q: verification_bar.%s cannot weaken base true requirement to false",
				baseWC.ID, chk.name)
		}
	}
	if vp.RequiredChecks != nil {
		for _, baseReq := range baseWC.VerificationBar.RequiredChecks {
			if !slices.Contains(*vp.RequiredChecks, baseReq) {
				return fmt.Errorf("workclass overlay: workclass %q: verification_bar.required_checks cannot remove base required check %q",
					baseWC.ID, baseReq)
			}
		}
	}
	return nil
}

func validateTenantScopeReposTightening(baseWC WorkClass, sp *scopePatch) error {
	if sp == nil || sp.Repos == nil {
		return nil
	}
	if len(baseWC.Scope.Repos) == 0 || slices.Contains(baseWC.Scope.Repos, "*") {
		return nil
	}
	if len(*sp.Repos) == 0 {
		return fmt.Errorf("workclass overlay: workclass %q: scope.repos cannot be emptied to widen base repo restriction %v",
			baseWC.ID, baseWC.Scope.Repos)
	}
	for _, r := range *sp.Repos {
		if r == "*" {
			return fmt.Errorf("workclass overlay: workclass %q: scope.repos cannot use wildcard \"*\" to widen base repo restriction %v",
				baseWC.ID, baseWC.Scope.Repos)
		}
		if !RepoAllowed(r, baseWC.Scope.Repos) {
			return fmt.Errorf("workclass overlay: workclass %q: scope.repos entry %q is outside base scope.repos %v",
				baseWC.ID, r, baseWC.Scope.Repos)
		}
	}
	return nil
}

func patternWeakensFloor(rem string, floor []string) bool {
	lowerRem := strings.ToLower(strings.TrimSpace(rem))
	for _, basePat := range floor {
		lowerBase := strings.ToLower(strings.TrimSpace(basePat))
		if lowerRem == lowerBase {
			return true
		}
		if prefix, ok := strings.CutSuffix(lowerBase, "/**"); ok {
			if lowerRem == prefix || strings.HasPrefix(lowerRem, prefix+"/") {
				return true
			}
		}
	}
	return false
}

func validatePlanningStore(p *planningStorePatch) (*PlanningStoreConfig, error) {
	if p == nil {
		return nil, nil
	}
	if p.Repo == "*" {
		return nil, errors.New("workclass overlay: planning_store.repo must name a concrete repository, not '*'")
	}
	if err := validateRepoBinding(p.Repo); err != nil {
		return nil, fmt.Errorf("workclass overlay: planning_store.repo: %w", err)
	}
	branch := strings.TrimSpace(p.Branch)
	if branch == "" {
		branch = "main"
	} else if branch != p.Branch || hasControlChars(branch) || strings.ContainsAny(branch, " \t\\") ||
		strings.HasPrefix(branch, "/") || strings.HasSuffix(branch, "/") || strings.Contains(branch, "..") {
		return nil, fmt.Errorf("workclass overlay: planning_store.branch %q is invalid", p.Branch)
	}
	specsPath := ""
	if p.SpecsPath != "" {
		clean, err := CanonicalizePath(p.SpecsPath)
		if err != nil {
			return nil, fmt.Errorf("workclass overlay: planning_store.specs_path: %w", err)
		}
		specsPath = clean
	}
	if p.AllowedSignersFile != "" && (strings.TrimSpace(p.AllowedSignersFile) != p.AllowedSignersFile || hasControlChars(p.AllowedSignersFile)) {
		return nil, fmt.Errorf("workclass overlay: planning_store.allowed_signers_file %q is invalid", p.AllowedSignersFile)
	}
	requireSigned := true
	if p.RequireSignedCommits != nil {
		requireSigned = *p.RequireSignedCommits
	}
	return &PlanningStoreConfig{
		Repo:                 p.Repo,
		Branch:               branch,
		SpecsPath:            specsPath,
		RequireSignedCommits: requireSigned,
		AllowedSignersFile:   p.AllowedSignersFile,
	}, nil
}

func applyWorkClassPatch(base WorkClass, p workClassPatch, protectedFloor []string) (WorkClass, error) {
	wc := base.Clone()
	if p.Description != nil {
		wc.Description = *p.Description
	}
	if p.DeliverableAdapter != nil {
		wc.DeliverableAdapter = *p.DeliverableAdapter
	}
	if p.Triggers != nil {
		wc.Triggers = slices.Clone(*p.Triggers)
	}
	if p.Lifecycle != nil {
		wc.Lifecycle = slices.Clone(*p.Lifecycle)
	}
	if p.Gates != nil {
		if p.Gates.PreExecute != nil {
			wc.Gates.PreExecute = *p.Gates.PreExecute
		}
		if p.Gates.Ship != nil {
			wc.Gates.Ship = *p.Gates.Ship
		}
	}
	if p.VerificationBar != nil {
		if p.VerificationBar.RequireTests != nil {
			wc.VerificationBar.RequireTests = *p.VerificationBar.RequireTests
		}
		if p.VerificationBar.RequireLint != nil {
			wc.VerificationBar.RequireLint = *p.VerificationBar.RequireLint
		}
		if p.VerificationBar.RequireCI != nil {
			wc.VerificationBar.RequireCI = *p.VerificationBar.RequireCI
		}
		if p.VerificationBar.RequireCriteriaReview != nil {
			wc.VerificationBar.RequireCriteriaReview = *p.VerificationBar.RequireCriteriaReview
		}
		if p.VerificationBar.RequireAdversarialReview != nil {
			wc.VerificationBar.RequireAdversarialReview = *p.VerificationBar.RequireAdversarialReview
		}
		if p.VerificationBar.AdversarialReviewAlias != nil {
			wc.VerificationBar.AdversarialReviewAlias = *p.VerificationBar.AdversarialReviewAlias
		}
		if p.VerificationBar.RequireLiveProof != nil {
			wc.VerificationBar.RequireLiveProof = *p.VerificationBar.RequireLiveProof
		}
		if p.VerificationBar.RequireDevVMProof != nil {
			wc.VerificationBar.RequireDevVMProof = *p.VerificationBar.RequireDevVMProof
		}
		if p.VerificationBar.RequiredChecks != nil {
			wc.VerificationBar.RequiredChecks = slices.Clone(*p.VerificationBar.RequiredChecks)
		}
		if p.VerificationBar.MaxReworkAttempts != nil {
			wc.VerificationBar.MaxReworkAttempts = *p.VerificationBar.MaxReworkAttempts
		}
	}
	if p.Scope != nil {
		if p.Scope.Repos != nil {
			wc.Scope.Repos = slices.Clone(*p.Scope.Repos)
		}
		if p.Scope.ProposalPaths != nil {
			for _, pat := range *p.Scope.ProposalPaths {
				if err := ValidateGlob(pat); err != nil {
					return WorkClass{}, fmt.Errorf("workclass overlay: workclass %q: invalid proposal_paths glob %q: %w", wc.ID, pat, err)
				}
			}
			wc.Scope.ProposalPaths = slices.Clone(*p.Scope.ProposalPaths)
		}
		for _, rem := range p.Scope.RemoveProtectedPaths {
			if err := ValidateGlob(rem); err != nil {
				return WorkClass{}, fmt.Errorf("workclass overlay: workclass %q: invalid remove_protected_paths glob %q: %w", wc.ID, rem, err)
			}
			if isMandatoryProtectedPath(rem) {
				return WorkClass{}, fmt.Errorf("workclass overlay: workclass %q: hard invariant violation: cannot remove mandatory protected_paths pattern %q", wc.ID, rem)
			}
			if len(protectedFloor) > 0 && patternWeakensFloor(rem, protectedFloor) {
				return WorkClass{}, fmt.Errorf("workclass overlay: workclass %q: cannot weaken base or mandatory protected_paths pattern %q", wc.ID, rem)
			}
		}
		if p.Scope.ProtectedPaths != nil {
			for _, pat := range *p.Scope.ProtectedPaths {
				if err := ValidateGlob(pat); err != nil {
					return WorkClass{}, fmt.Errorf("workclass overlay: workclass %q: invalid protected_paths glob %q: %w", wc.ID, pat, err)
				}
			}
			// Union semantics: overlays never need to copy mandatory or base
			// patterns verbatim, and protected boundaries are always retained.
			floor := mandatoryProtectedPaths
			if len(protectedFloor) > 0 {
				floor = protectedFloor
			}
			wc.Scope.ProtectedPaths = appendUniqueStrings(floor, *p.Scope.ProtectedPaths)
		}
		if len(p.Scope.RemoveProtectedPaths) > 0 {
			filtered := make([]string, 0, len(wc.Scope.ProtectedPaths))
			for _, existing := range wc.Scope.ProtectedPaths {
				removed := false
				for _, rem := range p.Scope.RemoveProtectedPaths {
					if strings.EqualFold(existing, rem) {
						removed = true
						break
					}
				}
				if !removed {
					filtered = append(filtered, existing)
				}
			}
			wc.Scope.ProtectedPaths = filtered
		}
		if len(p.Scope.AddProtectedPaths) > 0 {
			for _, add := range p.Scope.AddProtectedPaths {
				if err := ValidateGlob(add); err != nil {
					return WorkClass{}, fmt.Errorf("workclass overlay: workclass %q: invalid add_protected_paths glob %q: %w", wc.ID, add, err)
				}
			}
			wc.Scope.ProtectedPaths = appendUniqueStrings(wc.Scope.ProtectedPaths, p.Scope.AddProtectedPaths)
		}
	}
	if p.Budget != nil {
		if p.Budget.MaxUSD != nil {
			wc.Budget.MaxUSD = *p.Budget.MaxUSD
		}
		if p.Budget.MaxWallClock != nil {
			wc.Budget.MaxWallClock = *p.Budget.MaxWallClock
		}
		if p.Budget.MaxRetries != nil {
			wc.Budget.MaxRetries = *p.Budget.MaxRetries
		}
		if p.Budget.MaxOpenPRs != nil {
			wc.Budget.MaxOpenPRs = *p.Budget.MaxOpenPRs
		}
		if p.Budget.MaxSpawnDepth != nil {
			wc.Budget.MaxSpawnDepth = *p.Budget.MaxSpawnDepth
		}
		if p.Budget.Concurrency != nil {
			wc.Budget.Concurrency = *p.Budget.Concurrency
		}
	}
	if p.Escalation != nil {
		if p.Escalation.OnFailure != nil {
			wc.Escalation.OnFailure = *p.Escalation.OnFailure
		}
		if p.Escalation.OnBudgetExceed != nil {
			wc.Escalation.OnBudgetExceed = *p.Escalation.OnBudgetExceed
		}
		if p.Escalation.OnPolicyDenial != nil {
			wc.Escalation.OnPolicyDenial = *p.Escalation.OnPolicyDenial
		}
		if p.Escalation.Channel != nil {
			wc.Escalation.Channel = *p.Escalation.Channel
		}
		if p.Escalation.TargetWorkClass != nil {
			wc.Escalation.TargetWorkClass = *p.Escalation.TargetWorkClass
		}
	}
	return wc, nil
}

func appendUniqueStrings(base, extra []string) []string {
	out := make([]string, 0, len(base)+len(extra))
	seen := make(map[string]bool, len(base)+len(extra))
	for _, s := range base {
		if s == "" {
			continue
		}
		key := strings.ToLower(s)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, s)
	}
	for _, s := range extra {
		if s == "" {
			continue
		}
		key := strings.ToLower(s)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, s)
	}
	return out
}

// requireJSONObjectRoot rejects top-level JSON values that are not objects
// (such as "null", which encoding/json would otherwise decode into a zero
// struct without error).
func requireJSONObjectRoot(raw []byte, label string) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	// Let the typed decoder report malformed JSON syntax or EOF.
	if tok, err := dec.Token(); err == nil {
		if delim, ok := tok.(json.Delim); !ok || delim != '{' {
			return fmt.Errorf("workclass %s: root JSON value must be an object", label)
		}
	}
	return nil
}

// rejectDuplicateJSONKeys recursively checks every JSON object in raw for
// duplicate keys (case-insensitively, matching encoding/json struct field
// resolution), because encoding/json silently keeps the last key.
func rejectDuplicateJSONKeys(raw []byte, label string) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	// Let the typed decoder report malformed JSON syntax.
	if tok, err := dec.Token(); err == nil {
		return checkJSONTokenDuplicates(dec, tok, label, "")
	}
	return nil
}

func checkJSONTokenDuplicates(dec *json.Decoder, first json.Token, label, pathPrefix string) error {
	delim, ok := first.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]bool)
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				break
			}
			key, ok := keyTok.(string)
			if !ok {
				break
			}
			normKey := strings.ToLower(key)
			if seen[normKey] {
				loc := "root"
				if pathPrefix != "" {
					loc = pathPrefix
				}
				return fmt.Errorf("workclass %s: duplicate key %q in %s", label, key, loc)
			}
			seen[normKey] = true
			valTok, err := dec.Token()
			if err != nil {
				break
			}
			childPath := key
			if pathPrefix != "" {
				childPath = pathPrefix + "." + key
			}
			if err := checkJSONTokenDuplicates(dec, valTok, label, childPath); err != nil {
				return err
			}
		}
		_, _ = dec.Token() // consume closing '}'
	case '[':
		idx := 0
		for dec.More() {
			valTok, err := dec.Token()
			if err != nil {
				break
			}
			childPath := fmt.Sprintf("%s[%d]", pathPrefix, idx)
			if err := checkJSONTokenDuplicates(dec, valTok, label, childPath); err != nil {
				return err
			}
			idx++
		}
		_, _ = dec.Token() // consume closing ']'
	}
	return nil
}
