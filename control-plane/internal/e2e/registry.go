package e2e

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"go.yaml.in/yaml/v4"
)

const (
	// SchemaVersion is the supported flows.yaml schema version.
	SchemaVersion = 1

	// TierBehavioralE2E marks flows backed by a live end-to-end behavioral probe.
	TierBehavioralE2E = "behavioral_e2e"
	// TierStructuralOnly marks flows with only liveness/structural checks (scores 0).
	TierStructuralOnly = "structural_only"
	// TierUncovered marks known flows without a live behavioral E2E probe (scores 0).
	TierUncovered = "uncovered"

	// PriorityP0 marks critical core human and security flows.
	PriorityP0 = "P0"
	// PriorityP1 marks important platform workflows and resilience flows.
	PriorityP1 = "P1"
	// PriorityP2 marks secondary or optional extension flows.
	PriorityP2 = "P2"
)

// OutcomeStatus represents the execution result of a single E2E probe.
type OutcomeStatus string

const (
	OutcomePass     OutcomeStatus = "PASS"
	OutcomeFail     OutcomeStatus = "FAIL"
	OutcomeSkip     OutcomeStatus = "SKIP"
	OutcomeDeferred OutcomeStatus = "DEFERRED"
)

// ProfileSpec declares the static expected capabilities for a target profile.
type ProfileSpec struct {
	Description  string   `yaml:"description,omitempty" json:"description,omitempty"`
	Capabilities []string `yaml:"capabilities" json:"capabilities"`
}

// FlowSpec declares one canonical or overlay E2E flow.
type FlowSpec struct {
	ID          string              `yaml:"id" json:"id"`
	Title       string              `yaml:"title" json:"title"`
	Description string              `yaml:"description,omitempty" json:"description,omitempty"`
	Priority    string              `yaml:"priority" json:"priority"`
	Tier        string              `yaml:"tier" json:"tier"`
	Probe       string              `yaml:"probe,omitempty" json:"probe,omitempty"`
	Requires    []string            `yaml:"requires,omitempty" json:"requires,omitempty"`
	Covers      map[string][]string `yaml:"covers,omitempty" json:"covers,omitempty"`
}

// Registry is the parsed and optionally overlay-merged E2E flow registry.
type Registry struct {
	SchemaVersion int                    `yaml:"schema_version" json:"schema_version"`
	Profiles      map[string]ProfileSpec `yaml:"profiles" json:"profiles"`
	Ratchet       map[string]float64     `yaml:"ratchet" json:"ratchet"`
	Flows         []FlowSpec             `yaml:"flows" json:"flows"`
}

// OverlayDoc represents an external overlay YAML merged onto the base Registry.
type OverlayDoc struct {
	SchemaVersion int                    `yaml:"schema_version,omitempty"`
	Profiles      map[string]ProfileSpec `yaml:"profiles,omitempty"`
	Ratchet       map[string]float64     `yaml:"ratchet,omitempty"`
	Flows         []OverlayFlowSpec      `yaml:"flows,omitempty"`
	RemoveFlows   []string               `yaml:"remove_flows,omitempty"`
	DeleteFlows   []string               `yaml:"delete_flows,omitempty"`
	DisabledFlows []string               `yaml:"disabled_flows,omitempty"`
}

// OverlayFlowSpec allows additive updates or new flows in an overlay file while
// detecting prohibited removals or tier downgrades fail-closed.
type OverlayFlowSpec struct {
	ID          string              `yaml:"id"`
	Title       string              `yaml:"title,omitempty"`
	Description string              `yaml:"description,omitempty"`
	Priority    string              `yaml:"priority,omitempty"`
	Tier        string              `yaml:"tier,omitempty"`
	Probe       string              `yaml:"probe,omitempty"`
	Requires    []string            `yaml:"requires,omitempty"`
	Covers      map[string][]string `yaml:"covers,omitempty"`
	Deleted     bool                `yaml:"deleted,omitempty"`
	Removed     bool                `yaml:"removed,omitempty"`
	Disabled    bool                `yaml:"disabled,omitempty"`
}

// ProbeOutcome records the live execution result for a single probe.
type ProbeOutcome struct {
	Probe      string         `json:"probe"`
	FlowID     string         `json:"flow_id,omitempty"`
	Status     OutcomeStatus  `json:"status"`
	DurationMS int64          `json:"duration_ms"`
	Detail     string         `json:"detail,omitempty"`
	Error      string         `json:"error,omitempty"`
	External   bool           `json:"external,omitempty"`
	Artifacts  map[string]any `json:"artifacts,omitempty"`
}

// FlowEvaluation captures the coverage verdict for one registry flow.
type FlowEvaluation struct {
	ID         string        `json:"id"`
	Title      string        `json:"title"`
	Priority   string        `json:"priority"`
	Tier       string        `json:"tier"`
	Probe      string        `json:"probe,omitempty"`
	Applicable bool          `json:"applicable"`
	Covered    bool          `json:"covered"`
	Status     string        `json:"status"` // covered, failed, deferred, not_run, structural_only, uncovered, not_applicable
	DurationMS int64         `json:"duration_ms,omitempty"`
	Detail     string        `json:"detail,omitempty"`
	Error      string        `json:"error,omitempty"`
	External   bool          `json:"external,omitempty"`
	MissingReq []string      `json:"missing_requires,omitempty"`
	Outcome    OutcomeStatus `json:"outcome,omitempty"`
}

// PrioritySummary summarizes coverage metrics for one priority bucket (P0/P1/P2).
type PrioritySummary struct {
	Priority    string   `json:"priority"`
	Applicable  int      `json:"applicable"`
	Covered     int      `json:"covered"`
	Failed      int      `json:"failed"`
	Deferred    int      `json:"deferred"`
	CoveragePct float64  `json:"coverage_pct"`
	Gaps        []string `json:"gaps"`
}

// CoverageReport is the non-gaming scorecard produced by EvaluateCoverage.
type CoverageReport struct {
	Env            string                     `json:"env"`
	Profile        string                     `json:"profile"`
	Capabilities   []string                   `json:"capabilities"`
	Applicable     int                        `json:"applicable"`
	Covered        int                        `json:"covered"`
	Passed         int                        `json:"passed"`
	Failed         int                        `json:"failed"`
	Deferred       int                        `json:"deferred"`
	NotRun         int                        `json:"not_run"`
	NotApplicable  int                        `json:"not_applicable"`
	CoveragePct    float64                    `json:"coverage_pct"`
	RatchetFloor   float64                    `json:"ratchet_floor"`
	RatchetEnforce bool                       `json:"ratchet_enforced"`
	RatchetPassed  bool                       `json:"ratchet_passed"`
	ByPriority     map[string]PrioritySummary `json:"by_priority"`
	Gaps           []string                   `json:"gaps"`
	Flows          []FlowEvaluation           `json:"flows"`
}

// DiscoverFlowsPath finds e2e/flows.yaml from an explicit path, AO_E2E_FLOWS,
// or by walking up from startDir to the repository root.
func DiscoverFlowsPath(explicit string, startDir string) (string, error) {
	if p := strings.TrimSpace(explicit); p != "" {
		clean := filepath.Clean(p)
		if _, err := os.Stat(clean); err != nil {
			return "", fmt.Errorf("flows file %q: %w", clean, err)
		}
		return clean, nil
	}
	if envPath := strings.TrimSpace(os.Getenv("AO_E2E_FLOWS")); envPath != "" {
		clean := filepath.Clean(envPath)
		if _, err := os.Stat(clean); err != nil { // #nosec G703 -- operator-configured AO_E2E_FLOWS registry path
			return "", fmt.Errorf("AO_E2E_FLOWS %q: %w", clean, err)
		}
		return clean, nil
	}
	dir := strings.TrimSpace(startDir)
	if dir == "" {
		var err error
		dir, err = os.Getwd()
		if err != nil {
			return "", fmt.Errorf("resolve working directory: %w", err)
		}
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("resolve absolute directory: %w", err)
	}
	for {
		candidate := filepath.Join(abs, "e2e", "flows.yaml")
		if info, statErr := os.Stat(candidate); statErr == nil && !info.IsDir() {
			return candidate, nil
		}
		parent := filepath.Dir(abs)
		if parent == abs {
			break
		}
		abs = parent
	}
	return "", errors.New("could not locate e2e/flows.yaml (pass --flows or set AO_E2E_FLOWS)")
}

// LoadRegistry loads and validates the base e2e/flows.yaml and merges any
// supplied overlay YAML paths deterministically.
func LoadRegistry(basePath string, overlayPaths []string) (*Registry, error) {
	raw, err := os.ReadFile(filepath.Clean(basePath)) // #nosec G304 -- operator-supplied flows registry path
	if err != nil {
		return nil, fmt.Errorf("read base flows registry %q: %w", basePath, err)
	}
	reg, err := ParseRegistry(raw)
	if err != nil {
		return nil, fmt.Errorf("parse base flows registry %q: %w", basePath, err)
	}
	for _, op := range overlayPaths {
		trimmed := strings.TrimSpace(op)
		if trimmed == "" {
			continue
		}
		ovRaw, err := os.ReadFile(filepath.Clean(trimmed)) // #nosec G304 -- operator-supplied overlay path
		if err != nil {
			return nil, fmt.Errorf("read overlay %q: %w", trimmed, err)
		}
		if err := reg.MergeOverlayYAML(ovRaw); err != nil {
			return nil, fmt.Errorf("merge overlay %q: %w", trimmed, err)
		}
	}
	return reg, nil
}

// ParseRegistry parses and validates a base flows.yaml document.
func ParseRegistry(data []byte) (*Registry, error) {
	var reg Registry
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&reg); err != nil {
		return nil, fmt.Errorf("decode YAML: %w", err)
	}
	if err := reg.Validate(); err != nil {
		return nil, err
	}
	return &reg, nil
}

// Validate enforces structural invariants on the registry.
func (r *Registry) Validate() error {
	if r == nil {
		return errors.New("registry is nil")
	}
	if r.SchemaVersion != SchemaVersion {
		return fmt.Errorf("unsupported schema_version %d (want %d)", r.SchemaVersion, SchemaVersion)
	}
	if len(r.Profiles) == 0 {
		return errors.New("registry must declare at least one profile")
	}
	for name, prof := range r.Profiles {
		if strings.TrimSpace(name) == "" {
			return errors.New("profile name cannot be empty")
		}
		seenCap := make(map[string]struct{}, len(prof.Capabilities))
		for _, capName := range prof.Capabilities {
			c := strings.TrimSpace(capName)
			if c == "" {
				return fmt.Errorf("profile %q contains empty capability", name)
			}
			if _, dup := seenCap[c]; dup {
				return fmt.Errorf("profile %q contains duplicate capability %q", name, c)
			}
			seenCap[c] = struct{}{}
		}
	}
	if len(r.Ratchet) == 0 {
		return errors.New("registry must declare at least one ratchet floor")
	}
	for prof, floor := range r.Ratchet {
		if strings.TrimSpace(prof) == "" {
			return errors.New("ratchet profile key cannot be empty")
		}
		if math.IsNaN(floor) || math.IsInf(floor, 0) || floor < 0 || floor > 100 {
			return fmt.Errorf("ratchet.%s=%v must be between 0 and 100", prof, floor)
		}
	}
	if len(r.Flows) == 0 {
		return errors.New("registry must declare at least one flow")
	}
	seenID := make(map[string]struct{}, len(r.Flows))
	for i := range r.Flows {
		f := &r.Flows[i]
		if err := validateFlow(f); err != nil {
			return err
		}
		if _, dup := seenID[f.ID]; dup {
			return fmt.Errorf("duplicate flow id %q", f.ID)
		}
		seenID[f.ID] = struct{}{}
	}
	return nil
}

func validateFlow(f *FlowSpec) error {
	f.ID = strings.TrimSpace(f.ID)
	f.Title = strings.TrimSpace(f.Title)
	f.Priority = strings.ToUpper(strings.TrimSpace(f.Priority))
	f.Tier = strings.TrimSpace(f.Tier)
	f.Probe = strings.TrimSpace(f.Probe)

	if f.ID == "" {
		return errors.New("flow id is required")
	}
	if f.Title == "" {
		return fmt.Errorf("flow %q: title is required", f.ID)
	}
	switch f.Priority {
	case PriorityP0, PriorityP1, PriorityP2:
	default:
		return fmt.Errorf("flow %q: invalid priority %q (expected P0, P1, or P2)", f.ID, f.Priority)
	}
	switch f.Tier {
	case TierBehavioralE2E:
		if f.Probe == "" {
			return fmt.Errorf("flow %q: tier %q requires a non-empty probe id", f.ID, TierBehavioralE2E)
		}
	case TierStructuralOnly, TierUncovered:
	default:
		return fmt.Errorf("flow %q: invalid tier %q (expected behavioral_e2e, structural_only, or uncovered)", f.ID, f.Tier)
	}
	for i, req := range f.Requires {
		trimmed := strings.TrimSpace(req)
		if trimmed == "" {
			return fmt.Errorf("flow %q: empty capability in requires", f.ID)
		}
		f.Requires[i] = trimmed
	}
	for ns, vals := range f.Covers {
		if strings.TrimSpace(ns) == "" {
			return fmt.Errorf("flow %q: empty covers namespace", f.ID)
		}
		for i, v := range vals {
			trimmed := strings.TrimSpace(v)
			if trimmed == "" {
				return fmt.Errorf("flow %q: empty value in covers.%s", f.ID, ns)
			}
			vals[i] = trimmed
		}
	}
	return nil
}

// MergeOverlayYAML parses an overlay YAML document and merges it onto r with
// fail-closed anti-downgrade validation and set-union covers merging.
func (r *Registry) MergeOverlayYAML(data []byte) error {
	var ov OverlayDoc
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&ov); err != nil {
		return fmt.Errorf("decode overlay YAML: %w", err)
	}
	return r.MergeOverlay(ov)
}

// MergeOverlay merges ov into r deterministically and fail-closed.
func (r *Registry) MergeOverlay(ov OverlayDoc) error {
	if r == nil {
		return errors.New("base registry is nil")
	}
	if ov.SchemaVersion != 0 && ov.SchemaVersion != SchemaVersion {
		return fmt.Errorf("overlay schema_version %d unsupported (want %d)", ov.SchemaVersion, SchemaVersion)
	}
	if len(ov.RemoveFlows) > 0 || len(ov.DeleteFlows) > 0 || len(ov.DisabledFlows) > 0 {
		return errors.New("overlay anti-downgrade violation: deleting or disabling base flows is forbidden")
	}

	if r.Profiles == nil {
		r.Profiles = map[string]ProfileSpec{}
	}
	for name, prof := range ov.Profiles {
		cleanName := strings.TrimSpace(name)
		if cleanName == "" {
			return errors.New("overlay profile name cannot be empty")
		}
		existing, exists := r.Profiles[cleanName]
		if !exists {
			r.Profiles[cleanName] = ProfileSpec{
				Description:  strings.TrimSpace(prof.Description),
				Capabilities: unionStringSlice(nil, prof.Capabilities),
			}
			continue
		}
		desc := existing.Description
		if strings.TrimSpace(prof.Description) != "" {
			desc = strings.TrimSpace(prof.Description)
		}
		r.Profiles[cleanName] = ProfileSpec{
			Description:  desc,
			Capabilities: unionStringSlice(existing.Capabilities, prof.Capabilities),
		}
	}

	if r.Ratchet == nil {
		r.Ratchet = map[string]float64{}
	}
	for prof, floor := range ov.Ratchet {
		cleanProf := strings.TrimSpace(prof)
		if cleanProf == "" {
			return errors.New("overlay ratchet profile key cannot be empty")
		}
		if math.IsNaN(floor) || math.IsInf(floor, 0) || floor < 0 || floor > 100 {
			return fmt.Errorf("overlay ratchet.%s=%v must be between 0 and 100", cleanProf, floor)
		}
		r.Ratchet[cleanProf] = floor
	}

	indexByID := make(map[string]int, len(r.Flows))
	for i := range r.Flows {
		indexByID[r.Flows[i].ID] = i
	}

	seenInOverlay := make(map[string]struct{}, len(ov.Flows))
	for _, of := range ov.Flows {
		id := strings.TrimSpace(of.ID)
		if id == "" {
			return errors.New("overlay flow id is required")
		}
		if _, dup := seenInOverlay[id]; dup {
			return fmt.Errorf("overlay contains duplicate flow id %q", id)
		}
		seenInOverlay[id] = struct{}{}

		if of.Deleted || of.Removed || of.Disabled {
			return fmt.Errorf("overlay anti-downgrade violation: flow %q cannot be deleted or disabled", id)
		}

		idx, exists := indexByID[id]
		if !exists {
			nf := FlowSpec{
				ID:          id,
				Title:       strings.TrimSpace(of.Title),
				Description: strings.TrimSpace(of.Description),
				Priority:    strings.ToUpper(strings.TrimSpace(of.Priority)),
				Tier:        strings.TrimSpace(of.Tier),
				Probe:       strings.TrimSpace(of.Probe),
				Requires:    unionStringSlice(nil, of.Requires),
				Covers:      mergeCovers(nil, of.Covers),
			}
			if err := validateFlow(&nf); err != nil {
				return fmt.Errorf("overlay new flow: %w", err)
			}
			r.Flows = append(r.Flows, nf)
			indexByID[id] = len(r.Flows) - 1
			continue
		}

		// Merging onto an existing base flow.
		base := r.Flows[idx]
		newTier := strings.TrimSpace(of.Tier)
		if newTier != "" {
			if base.Tier == TierBehavioralE2E && newTier != TierBehavioralE2E {
				return fmt.Errorf("overlay anti-downgrade violation: flow %q cannot be downgraded from %q to %q", id, base.Tier, newTier)
			}
			base.Tier = newTier
		}
		if strings.TrimSpace(of.Probe) != "" {
			base.Probe = strings.TrimSpace(of.Probe)
		}
		if strings.TrimSpace(of.Title) != "" {
			base.Title = strings.TrimSpace(of.Title)
		}
		if strings.TrimSpace(of.Description) != "" {
			base.Description = strings.TrimSpace(of.Description)
		}
		if strings.TrimSpace(of.Priority) != "" {
			base.Priority = strings.ToUpper(strings.TrimSpace(of.Priority))
		}
		if len(of.Requires) > 0 {
			// Prevent overlays from silently excluding base flows from profile denominators
			// by adding stricter capability gates onto an existing flow.
			for _, req := range of.Requires {
				reqClean := strings.TrimSpace(req)
				if reqClean != "" && !slices.Contains(base.Requires, reqClean) {
					return fmt.Errorf("overlay anti-downgrade violation: flow %q cannot add new capability gate %q to a base flow", id, reqClean)
				}
			}
		}
		base.Covers = mergeCovers(base.Covers, of.Covers)
		if err := validateFlow(&base); err != nil {
			return fmt.Errorf("overlay merged flow: %w", err)
		}
		r.Flows[idx] = base
	}

	return r.Validate()
}

// ResolveProfile returns the profile name, static capabilities, and ratchet
// floor for env. Falls back to "default" when env is not explicitly declared.
func (r *Registry) ResolveProfile(env string) (profileName string, caps []string, ratchetFloor float64, err error) {
	if r == nil {
		return "", nil, 0, errors.New("registry is nil")
	}
	target := strings.TrimSpace(env)
	if target == "" {
		target = "default"
	}
	prof, ok := r.Profiles[target]
	profileName = target
	if !ok {
		prof, ok = r.Profiles["default"]
		profileName = "default"
		if !ok {
			return "", nil, 0, fmt.Errorf("profile %q not found and no default profile declared", target)
		}
	}
	caps = slices.Clone(prof.Capabilities)
	sort.Strings(caps)

	floor, hasFloor := r.Ratchet[target]
	if !hasFloor {
		floor, hasFloor = r.Ratchet[profileName]
	}
	if !hasFloor {
		floor = r.Ratchet["default"]
	}
	return profileName, caps, floor, nil
}

// ApplicableFlows returns all flows whose `requires:` are a subset of the
// statically declared capabilities for env.
func (r *Registry) ApplicableFlows(env string) ([]FlowSpec, error) {
	_, caps, _, err := r.ResolveProfile(env)
	if err != nil {
		return nil, err
	}
	capSet := make(map[string]struct{}, len(caps))
	for _, c := range caps {
		capSet[c] = struct{}{}
	}
	var out []FlowSpec
	for _, f := range r.Flows {
		if len(missingCapabilities(f.Requires, capSet)) == 0 {
			out = append(out, f)
		}
	}
	return out, nil
}

// EvaluateCoverage computes the non-gaming coverage scorecard for env using
// static profile capabilities and the recorded probe outcomes.
func EvaluateCoverage(reg *Registry, env string, outcomes map[string]ProbeOutcome, enforceRatchet bool) (*CoverageReport, error) {
	profileName, caps, floor, err := reg.ResolveProfile(env)
	if err != nil {
		return nil, err
	}
	capSet := make(map[string]struct{}, len(caps))
	for _, c := range caps {
		capSet[c] = struct{}{}
	}

	report := &CoverageReport{
		Env:            strings.TrimSpace(env),
		Profile:        profileName,
		Capabilities:   caps,
		RatchetFloor:   floor,
		RatchetEnforce: enforceRatchet,
		ByPriority: map[string]PrioritySummary{
			PriorityP0: {Priority: PriorityP0, Gaps: []string{}},
			PriorityP1: {Priority: PriorityP1, Gaps: []string{}},
			PriorityP2: {Priority: PriorityP2, Gaps: []string{}},
		},
		Gaps:  []string{},
		Flows: make([]FlowEvaluation, 0, len(reg.Flows)),
	}
	if report.Env == "" {
		report.Env = profileName
	}

	for _, f := range reg.Flows {
		missing := missingCapabilities(f.Requires, capSet)
		if len(missing) > 0 {
			report.NotApplicable++
			report.Flows = append(report.Flows, FlowEvaluation{
				ID:         f.ID,
				Title:      f.Title,
				Priority:   f.Priority,
				Tier:       f.Tier,
				Probe:      f.Probe,
				Applicable: false,
				Covered:    false,
				Status:     "not_applicable",
				MissingReq: missing,
			})
			continue
		}

		report.Applicable++
		ps := report.ByPriority[f.Priority]
		ps.Applicable++

		ev := FlowEvaluation{
			ID:         f.ID,
			Title:      f.Title,
			Priority:   f.Priority,
			Tier:       f.Tier,
			Probe:      f.Probe,
			Applicable: true,
		}

		switch f.Tier {
		case TierStructuralOnly:
			ev.Status = TierStructuralOnly
			ev.Covered = false
			report.Gaps = append(report.Gaps, f.ID)
			ps.Gaps = append(ps.Gaps, f.ID)
		case TierUncovered:
			ev.Status = TierUncovered
			ev.Covered = false
			report.Gaps = append(report.Gaps, f.ID)
			ps.Gaps = append(ps.Gaps, f.ID)
		case TierBehavioralE2E:
			oc, hasOutcome := lookupOutcome(outcomes, f)
			if !hasOutcome {
				ev.Status = "not_run"
				ev.Covered = false
				report.NotRun++
				report.Gaps = append(report.Gaps, f.ID)
				ps.Gaps = append(ps.Gaps, f.ID)
			} else {
				ev.Outcome = oc.Status
				ev.DurationMS = oc.DurationMS
				ev.Detail = oc.Detail
				ev.Error = oc.Error
				ev.External = oc.External
				switch oc.Status {
				case OutcomePass:
					ev.Status = "covered"
					ev.Covered = true
					report.Covered++
					report.Passed++
					ps.Covered++
				case OutcomeFail:
					ev.Status = "failed"
					ev.Covered = false
					report.Failed++
					ps.Failed++
					report.Gaps = append(report.Gaps, f.ID)
					ps.Gaps = append(ps.Gaps, f.ID)
				case OutcomeDeferred:
					ev.Status = "deferred"
					ev.Covered = false
					report.Deferred++
					ps.Deferred++
					report.Gaps = append(report.Gaps, f.ID)
					ps.Gaps = append(ps.Gaps, f.ID)
				default:
					ev.Status = "not_run"
					ev.Covered = false
					report.NotRun++
					report.Gaps = append(report.Gaps, f.ID)
					ps.Gaps = append(ps.Gaps, f.ID)
				}
			}
		}

		report.ByPriority[f.Priority] = ps
		report.Flows = append(report.Flows, ev)
	}

	if report.Applicable > 0 {
		report.CoveragePct = roundPct(float64(report.Covered) * 100.0 / float64(report.Applicable))
	}
	for prio, ps := range report.ByPriority {
		if ps.Applicable > 0 {
			ps.CoveragePct = roundPct(float64(ps.Covered) * 100.0 / float64(ps.Applicable))
		}
		report.ByPriority[prio] = ps
	}

	report.RatchetPassed = report.Failed == 0 && (report.CoveragePct+1e-9 >= report.RatchetFloor)
	return report, nil
}

// LoadExternalResults parses an external probe results JSON file produced by
// downstream test harnesses (supporting `{"results": [...]}`, raw arrays, or
// probe-keyed maps).
func LoadExternalResults(path string) (map[string]ProbeOutcome, error) {
	raw, err := os.ReadFile(filepath.Clean(path)) // #nosec G304 -- operator-supplied external results JSON path
	if err != nil {
		return nil, fmt.Errorf("read external results %q: %w", path, err)
	}
	return ParseExternalResults(raw)
}

// ParseExternalResults decodes external probe outcome JSON into a probe/flow
// keyed map with normalized status values.
func ParseExternalResults(raw []byte) (map[string]ProbeOutcome, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("external results JSON is empty")
	}
	out := map[string]ProbeOutcome{}

	add := func(oc ProbeOutcome) error {
		oc.Probe = strings.TrimSpace(oc.Probe)
		oc.FlowID = strings.TrimSpace(oc.FlowID)
		if oc.Probe == "" && oc.FlowID == "" {
			return errors.New("external result entry missing both probe and flow_id")
		}
		norm, err := normalizeOutcomeStatus(string(oc.Status))
		if err != nil {
			return fmt.Errorf("external result %q: %w", firstNonEmptyStr(oc.Probe, oc.FlowID), err)
		}
		oc.Status = norm
		oc.External = true
		if oc.Probe != "" {
			out[oc.Probe] = oc
		}
		if oc.FlowID != "" {
			out[oc.FlowID] = oc
		}
		return nil
	}

	if trimmed[0] == '[' {
		var list []ProbeOutcome
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, fmt.Errorf("decode external results array: %w", err)
		}
		for _, item := range list {
			if err := add(item); err != nil {
				return nil, err
			}
		}
		return out, nil
	}

	var envelope struct {
		Results []ProbeOutcome `json:"results"`
	}
	if err := json.Unmarshal(trimmed, &envelope); err == nil && envelope.Results != nil {
		for _, item := range envelope.Results {
			if err := add(item); err != nil {
				return nil, err
			}
		}
		return out, nil
	}

	var byKey map[string]ProbeOutcome
	if err := json.Unmarshal(trimmed, &byKey); err != nil {
		return nil, fmt.Errorf("decode external results object: %w", err)
	}
	for k, item := range byKey {
		if strings.TrimSpace(item.Probe) == "" && strings.TrimSpace(item.FlowID) == "" {
			item.Probe = k
		}
		if err := add(item); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func normalizeOutcomeStatus(raw string) (OutcomeStatus, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "PASS", "PASSED", "OK":
		return OutcomePass, nil
	case "FAIL", "FAILED", "ERROR":
		return OutcomeFail, nil
	case "SKIP", "SKIPPED":
		return OutcomeSkip, nil
	case "DEFERRED":
		return OutcomeDeferred, nil
	default:
		return "", fmt.Errorf("unknown probe outcome status %q", raw)
	}
}

func lookupOutcome(outcomes map[string]ProbeOutcome, f FlowSpec) (ProbeOutcome, bool) {
	if len(outcomes) == 0 {
		return ProbeOutcome{}, false
	}
	if f.Probe != "" {
		if oc, ok := outcomes[f.Probe]; ok {
			return oc, true
		}
	}
	if oc, ok := outcomes[f.ID]; ok {
		return oc, true
	}
	return ProbeOutcome{}, false
}

func missingCapabilities(required []string, available map[string]struct{}) []string {
	var missing []string
	for _, req := range required {
		if _, ok := available[req]; !ok {
			missing = append(missing, req)
		}
	}
	return missing
}

func unionStringSlice(base, extra []string) []string {
	out := make([]string, 0, len(base)+len(extra))
	seen := make(map[string]struct{}, len(base)+len(extra))
	for _, s := range base {
		c := strings.TrimSpace(s)
		if c == "" {
			continue
		}
		if _, ok := seen[c]; !ok {
			seen[c] = struct{}{}
			out = append(out, c)
		}
	}
	for _, s := range extra {
		c := strings.TrimSpace(s)
		if c == "" {
			continue
		}
		if _, ok := seen[c]; !ok {
			seen[c] = struct{}{}
			out = append(out, c)
		}
	}
	return out
}

func mergeCovers(base, extra map[string][]string) map[string][]string {
	if len(base) == 0 && len(extra) == 0 {
		return nil
	}
	out := make(map[string][]string, len(base)+len(extra))
	for k, vals := range base {
		out[k] = unionStringSlice(nil, vals)
	}
	for k, vals := range extra {
		cleanKey := strings.TrimSpace(k)
		if cleanKey == "" {
			continue
		}
		out[cleanKey] = unionStringSlice(out[cleanKey], vals)
	}
	return out
}

func roundPct(v float64) float64 {
	return math.Round(v*100) / 100
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
