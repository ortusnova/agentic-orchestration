// Package workclass defines the declarative WorkClass schema, embedded generic
// upstream presets, deployment overlay loader, and pure deterministic
// fail-closed policy engine for the control plane.
package workclass

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Preset IDs for the embedded generic upstream WorkClass catalog.
const (
	PresetArchBoundary         = "arch-boundary"
	PresetAutonomousFeature    = "autonomous-feature"
	PresetOpsTriage            = "ops-triage"
	PresetOpsRepair            = "ops-repair"
	PresetReleaseSteward       = "release-steward"
	PresetSpecSteward          = "spec-steward"
	PresetPlannerSteward       = "planner-steward"
	PresetResearchSpike        = "research-spike"
	PresetUpstreamContribution = "upstream-contribution"
)

// slugPattern validates WorkClass, node, and check identifiers.
var slugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// mandatoryProtectedPaths are hard-invariant protected path globs that every
// WorkClass MUST retain. An overlay may add to protected_paths, never remove
// any of these patterns.
var mandatoryProtectedPaths = []string{
	"**/workclass*.json",
	"**/workclass*.yaml",
	"**/workclass*.yml",
	"control-plane/internal/workclass/**",
	".github/workflows/**",
	".forgejo/workflows/**",
	"**/nono/**",
}

// MandatoryProtectedPaths returns a copy of the hard-invariant protected path
// patterns enforced on every WorkClass.
func MandatoryProtectedPaths() []string {
	return slices.Clone(mandatoryProtectedPaths)
}

// DeliverableAdapter identifies the domain-isolated Deliverable Adapter that
// executes a WorkClass lifecycle.
type DeliverableAdapter string

const (
	AdapterEngineering DeliverableAdapter = "engineering"
	AdapterPlanning    DeliverableAdapter = "planning"
	AdapterOps         DeliverableAdapter = "ops"
	AdapterResearch    DeliverableAdapter = "research"
	AdapterContent     DeliverableAdapter = "content"
	AdapterSupport     DeliverableAdapter = "support"
)

// KnownAdapters returns every valid DeliverableAdapter in sorted order.
func KnownAdapters() []DeliverableAdapter {
	return []DeliverableAdapter{
		AdapterContent,
		AdapterEngineering,
		AdapterOps,
		AdapterPlanning,
		AdapterResearch,
		AdapterSupport,
	}
}

// Valid reports whether a is a known DeliverableAdapter.
func (a DeliverableAdapter) Valid() bool {
	return slices.Contains(KnownAdapters(), a)
}

// Trigger identifies an event source eligible to initiate a WorkClass.
type Trigger string

const (
	TriggerAlert       Trigger = "alert"
	TriggerCIFailure   Trigger = "ci_failure"
	TriggerDrift       Trigger = "drift"
	TriggerHumanSigned Trigger = "human_signed"
	TriggerIssue       Trigger = "issue"
	TriggerManual      Trigger = "manual"
	TriggerPRReview    Trigger = "pr_review"
	TriggerSchedule    Trigger = "schedule"
	TriggerSpawned     Trigger = "spawned"
	TriggerWebhook     Trigger = "webhook"
)

// KnownTriggers returns every valid Trigger in sorted order.
func KnownTriggers() []Trigger {
	return []Trigger{
		TriggerAlert,
		TriggerCIFailure,
		TriggerDrift,
		TriggerHumanSigned,
		TriggerIssue,
		TriggerManual,
		TriggerPRReview,
		TriggerSchedule,
		TriggerSpawned,
		TriggerWebhook,
	}
}

// Valid reports whether t is a known Trigger.
func (t Trigger) Valid() bool {
	return slices.Contains(KnownTriggers(), t)
}

// LifecycleStage names one ordered stage of a WorkClass deliverable lifecycle.
type LifecycleStage string

const (
	StagePrepareWorkspace LifecycleStage = "prepare_workspace"
	StageExecuteSession   LifecycleStage = "execute_session"
	StageVerifyGate       LifecycleStage = "verify_gate"
	StageShipDeliverable  LifecycleStage = "ship_deliverable"
)

// KnownLifecycleStages returns every valid LifecycleStage in sorted order.
func KnownLifecycleStages() []LifecycleStage {
	return []LifecycleStage{
		StageExecuteSession,
		StagePrepareWorkspace,
		StageShipDeliverable,
		StageVerifyGate,
	}
}

// Valid reports whether s is a known LifecycleStage.
func (s LifecycleStage) Valid() bool {
	return slices.Contains(KnownLifecycleStages(), s)
}

// GatePhase identifies which execution boundary a gate governs.
type GatePhase string

const (
	GatePhasePreExecute GatePhase = "pre_execute"
	GatePhaseShip       GatePhase = "ship"
)

// GatePolicy defines the admission or shipping rule enforced at a gate.
type GatePolicy string

const (
	GateAuto           GatePolicy = "auto"
	GateAutoMerge      GatePolicy = "auto_merge"
	GateDeny           GatePolicy = "deny"
	GateHumanApproval  GatePolicy = "human_approval"
	GatePRReview       GatePolicy = "pr_review"
	GateReportOnly     GatePolicy = "report_only"
	GateSignedApproval GatePolicy = "signed_approval"
)

// KnownPreExecuteGates returns every valid pre_execute GatePolicy in sorted order.
func KnownPreExecuteGates() []GatePolicy {
	return []GatePolicy{
		GateAuto,
		GateDeny,
		GateHumanApproval,
		GateSignedApproval,
	}
}

// KnownShipGates returns every valid ship GatePolicy in sorted order.
func KnownShipGates() []GatePolicy {
	return []GatePolicy{
		GateAutoMerge,
		GateDeny,
		GateHumanApproval,
		GatePRReview,
		GateReportOnly,
		GateSignedApproval,
	}
}

// ValidForPreExecute reports whether g is valid as a pre_execute gate.
func (g GatePolicy) ValidForPreExecute() bool {
	return slices.Contains(KnownPreExecuteGates(), g)
}

// ValidForShip reports whether g is valid as a ship gate.
func (g GatePolicy) ValidForShip() bool {
	return slices.Contains(KnownShipGates(), g)
}

// Gates configures the admission (pre_execute) and delivery (ship) gates of a WorkClass.
type Gates struct {
	PreExecute GatePolicy `json:"pre_execute"`
	Ship       GatePolicy `json:"ship"`
}

// VerificationBar declares the verification checks required before shipping.
type VerificationBar struct {
	RequireTests          bool     `json:"require_tests,omitempty"`
	RequireLint           bool     `json:"require_lint,omitempty"`
	RequireCI             bool     `json:"require_ci,omitempty"`
	RequireCriteriaReview bool     `json:"require_criteria_review,omitempty"`
	RequireLiveProof      bool     `json:"require_live_proof,omitempty"`
	RequiredChecks        []string `json:"required_checks,omitempty"`
}

// HasRequirements reports whether at least one verification requirement is enabled.
func (v VerificationBar) HasRequirements() bool {
	return v.RequireTests || v.RequireLint || v.RequireCI ||
		v.RequireCriteriaReview || v.RequireLiveProof || len(v.RequiredChecks) > 0
}

// Scope constrains which repositories and paths a WorkClass may affect.
type Scope struct {
	Repos          []string `json:"repos,omitempty"`
	ProtectedPaths []string `json:"protected_paths"`
}

// Duration wraps time.Duration for clean Go duration JSON encoding (e.g. "30m", "2h").
type Duration time.Duration

// Duration returns the underlying time.Duration value.
func (d Duration) Duration() time.Duration { return time.Duration(d) }

// MarshalJSON encodes d as a Go duration string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON decodes a Go duration string (e.g. "45m"). Numeric durations
// are rejected so units are always explicit.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var raw string
	if err := json.Unmarshal(b, &raw); err != nil {
		return fmt.Errorf("duration must be a quoted string (e.g. \"30m\"): %w", err)
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return errors.New("duration must not be empty")
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", raw, err)
	}
	*d = Duration(parsed)
	return nil
}

// Budget bounds cost, wall-clock runtime, retries, open PRs, spawn recursion,
// and concurrency for a WorkClass. All bounds must be strictly positive.
type Budget struct {
	MaxUSD        float64  `json:"max_usd"`
	MaxWallClock  Duration `json:"max_wall_clock"`
	MaxRetries    int      `json:"max_retries"`
	MaxOpenPRs    int      `json:"max_open_prs"`
	MaxSpawnDepth int      `json:"max_spawn_depth"`
	Concurrency   int      `json:"concurrency"`
}

// EscalationAction defines what happens when a WorkClass hits failure, budget,
// or policy denial boundaries.
type EscalationAction string

const (
	EscalationFallbackClass EscalationAction = "fallback_workclass"
	EscalationHalt          EscalationAction = "halt"
	EscalationHumanReview   EscalationAction = "human_review"
	EscalationNotify        EscalationAction = "notify"
)

// KnownEscalationActions returns every valid EscalationAction in sorted order.
func KnownEscalationActions() []EscalationAction {
	return []EscalationAction{
		EscalationFallbackClass,
		EscalationHalt,
		EscalationHumanReview,
		EscalationNotify,
	}
}

// Valid reports whether a is a known EscalationAction.
func (a EscalationAction) Valid() bool {
	return slices.Contains(KnownEscalationActions(), a)
}

// Escalation configures operator escalation behavior on errors and policy stops.
type Escalation struct {
	OnFailure       EscalationAction `json:"on_failure"`
	OnBudgetExceed  EscalationAction `json:"on_budget_exceed"`
	OnPolicyDenial  EscalationAction `json:"on_policy_denial"`
	Channel         string           `json:"channel,omitempty"`
	TargetWorkClass string           `json:"target_workclass,omitempty"`
}

// WorkClass is the declarative policy specification for one autonomous work class.
type WorkClass struct {
	ID                 string             `json:"id"`
	Description        string             `json:"description,omitempty"`
	DeliverableAdapter DeliverableAdapter `json:"deliverable_adapter"`
	Triggers           []Trigger          `json:"triggers"`
	Lifecycle          []LifecycleStage   `json:"lifecycle"`
	Gates              Gates              `json:"gates"`
	VerificationBar    VerificationBar    `json:"verification_bar"`
	Scope              Scope              `json:"scope"`
	Budget             Budget             `json:"budget"`
	Escalation         Escalation         `json:"escalation"`
}

// Clone returns a deep copy of w so callers cannot mutate catalog state.
func (w WorkClass) Clone() WorkClass {
	w.Triggers = slices.Clone(w.Triggers)
	w.Lifecycle = slices.Clone(w.Lifecycle)
	w.VerificationBar.RequiredChecks = slices.Clone(w.VerificationBar.RequiredChecks)
	w.Scope.Repos = slices.Clone(w.Scope.Repos)
	w.Scope.ProtectedPaths = slices.Clone(w.Scope.ProtectedPaths)
	return w
}

// PlanningStoreConfig configures the Git-backed planning store bound by a
// deployment overlay (e.g. specs/story approvals in Git).
type PlanningStoreConfig struct {
	Repo                 string `json:"repo"`
	Branch               string `json:"branch,omitempty"`
	SpecsPath            string `json:"specs_path,omitempty"`
	RequireSignedCommits bool   `json:"require_signed_commits"`
	AllowedSignersFile   string `json:"allowed_signers_file,omitempty"`
}

// Catalog holds the validated, immutable set of resolved WorkClasses together
// with any node-level metadata and planning store binding from the overlay.
type Catalog struct {
	version       string
	node          string
	planningStore *PlanningStoreConfig
	classes       map[string]WorkClass
}

// Version returns the resolved catalog schema version.
func (c *Catalog) Version() string {
	if c == nil {
		return ""
	}
	return c.version
}

// Node returns the optional node identifier declared by the deployment overlay.
func (c *Catalog) Node() string {
	if c == nil {
		return ""
	}
	return c.node
}

// PlanningStore returns a copy of the configured planning store binding, if any.
func (c *Catalog) PlanningStore() *PlanningStoreConfig {
	if c == nil || c.planningStore == nil {
		return nil
	}
	cp := *c.planningStore
	return &cp
}

// Get returns a deep copy of the WorkClass with the given ID.
func (c *Catalog) Get(id string) (WorkClass, bool) {
	if c == nil {
		return WorkClass{}, false
	}
	wc, ok := c.classes[id]
	if !ok {
		return WorkClass{}, false
	}
	return wc.Clone(), true
}

// IDs returns every resolved WorkClass ID in deterministic sorted order.
func (c *Catalog) IDs() []string {
	if c == nil || len(c.classes) == 0 {
		return nil
	}
	ids := make([]string, 0, len(c.classes))
	for id := range c.classes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// All returns deep copies of all resolved WorkClasses in deterministic sorted order.
func (c *Catalog) All() []WorkClass {
	if c == nil || len(c.classes) == 0 {
		return nil
	}
	ids := c.IDs()
	out := make([]WorkClass, 0, len(ids))
	for _, id := range ids {
		out = append(out, c.classes[id].Clone())
	}
	return out
}

// Validate checks every schema, enum, glob, budget, escalation, and
// hard-invariant constraint on w, failing closed on any violation.
func (w WorkClass) Validate() error {
	if !slugPattern.MatchString(w.ID) {
		return fmt.Errorf("workclass: invalid id %q: must match %s", w.ID, slugPattern.String())
	}
	if !w.DeliverableAdapter.Valid() {
		return fmt.Errorf("workclass %q: unknown deliverable_adapter %q (want one of %s)",
			w.ID, w.DeliverableAdapter, joinKinds(KnownAdapters()))
	}
	if len(w.Triggers) == 0 {
		return fmt.Errorf("workclass %q: triggers must not be empty", w.ID)
	}
	seenTriggers := make(map[Trigger]bool, len(w.Triggers))
	for _, tr := range w.Triggers {
		if !tr.Valid() {
			return fmt.Errorf("workclass %q: unknown trigger %q (want one of %s)",
				w.ID, tr, joinKinds(KnownTriggers()))
		}
		if seenTriggers[tr] {
			return fmt.Errorf("workclass %q: duplicate trigger %q", w.ID, tr)
		}
		seenTriggers[tr] = true
	}
	if len(w.Lifecycle) == 0 {
		return fmt.Errorf("workclass %q: lifecycle must not be empty", w.ID)
	}
	seenStages := make(map[LifecycleStage]bool, len(w.Lifecycle))
	for _, st := range w.Lifecycle {
		if !st.Valid() {
			return fmt.Errorf("workclass %q: unknown lifecycle stage %q (want one of %s)",
				w.ID, st, joinKinds(KnownLifecycleStages()))
		}
		if seenStages[st] {
			return fmt.Errorf("workclass %q: duplicate lifecycle stage %q", w.ID, st)
		}
		seenStages[st] = true
	}
	if !w.Gates.PreExecute.ValidForPreExecute() {
		return fmt.Errorf("workclass %q: unknown pre_execute gate %q (want one of %s)",
			w.ID, w.Gates.PreExecute, joinKinds(KnownPreExecuteGates()))
	}
	if !w.Gates.Ship.ValidForShip() {
		return fmt.Errorf("workclass %q: unknown ship gate %q (want one of %s)",
			w.ID, w.Gates.Ship, joinKinds(KnownShipGates()))
	}
	if w.ID == PresetArchBoundary {
		if w.Gates.PreExecute != GateSignedApproval && w.Gates.PreExecute != GateDeny {
			return fmt.Errorf("workclass %q: hard invariant violation: pre_execute gate %q weakens mandatory signed_approval",
				w.ID, w.Gates.PreExecute)
		}
		if w.Gates.Ship != GateSignedApproval && w.Gates.Ship != GateDeny {
			return fmt.Errorf("workclass %q: hard invariant violation: ship gate %q weakens mandatory signed_approval",
				w.ID, w.Gates.Ship)
		}
	}
	seenChecks := make(map[string]bool, len(w.VerificationBar.RequiredChecks))
	for _, ch := range w.VerificationBar.RequiredChecks {
		if strings.TrimSpace(ch) == "" || strings.TrimSpace(ch) != ch || hasControlChars(ch) {
			return fmt.Errorf("workclass %q: invalid required check name %q", w.ID, ch)
		}
		if seenChecks[ch] {
			return fmt.Errorf("workclass %q: duplicate required check %q", w.ID, ch)
		}
		seenChecks[ch] = true
	}
	if err := validateScope(w.ID, w.Scope); err != nil {
		return err
	}
	if err := validateBudget(w.ID, w.Budget); err != nil {
		return err
	}
	if err := validateEscalation(w.ID, w.Escalation); err != nil {
		return err
	}
	return nil
}

func validateScope(id string, sc Scope) error {
	seenRepos := make(map[string]bool, len(sc.Repos))
	for _, repo := range sc.Repos {
		if err := validateRepoBinding(repo); err != nil {
			return fmt.Errorf("workclass %q: scope.repos: %w", id, err)
		}
		if seenRepos[repo] {
			return fmt.Errorf("workclass %q: duplicate repo binding %q", id, repo)
		}
		seenRepos[repo] = true
	}
	seenPaths := make(map[string]bool, len(sc.ProtectedPaths))
	for _, pat := range sc.ProtectedPaths {
		if err := ValidateGlob(pat); err != nil {
			return fmt.Errorf("workclass %q: invalid protected_paths glob %q: %w", id, pat, err)
		}
		seenPaths[pat] = true
	}
	for _, req := range mandatoryProtectedPaths {
		if !seenPaths[req] {
			return fmt.Errorf("workclass %q: hard invariant violation: mandatory protected_paths pattern %q is missing", id, req)
		}
	}
	return nil
}

func validateRepoBinding(repo string) error {
	if repo == "" || strings.TrimSpace(repo) != repo || hasControlChars(repo) {
		return fmt.Errorf("invalid repo binding %q", repo)
	}
	if repo == "*" {
		return nil
	}
	if strings.ContainsAny(repo, " \t\\") || strings.HasPrefix(repo, "/") || strings.HasSuffix(repo, "/") {
		return fmt.Errorf("invalid repo binding %q", repo)
	}
	for seg := range strings.SplitSeq(repo, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("invalid repo binding %q", repo)
		}
	}
	return nil
}

func validateBudget(id string, b Budget) error {
	if math.IsNaN(b.MaxUSD) || math.IsInf(b.MaxUSD, 0) || b.MaxUSD <= 0 {
		return fmt.Errorf("workclass %q: budget.max_usd must be finite and > 0 (got %v)", id, b.MaxUSD)
	}
	if b.MaxWallClock.Duration() <= 0 {
		return fmt.Errorf("workclass %q: budget.max_wall_clock must be > 0 (got %s)", id, b.MaxWallClock.Duration())
	}
	if b.MaxRetries <= 0 {
		return fmt.Errorf("workclass %q: budget.max_retries must be > 0 (got %d)", id, b.MaxRetries)
	}
	if b.MaxOpenPRs <= 0 {
		return fmt.Errorf("workclass %q: budget.max_open_prs must be > 0 (got %d)", id, b.MaxOpenPRs)
	}
	if b.MaxSpawnDepth <= 0 {
		return fmt.Errorf("workclass %q: budget.max_spawn_depth must be > 0 (got %d)", id, b.MaxSpawnDepth)
	}
	if b.Concurrency <= 0 {
		return fmt.Errorf("workclass %q: budget.concurrency must be > 0 (got %d)", id, b.Concurrency)
	}
	return nil
}

func validateEscalation(id string, e Escalation) error {
	if !e.OnFailure.Valid() {
		return fmt.Errorf("workclass %q: unknown escalation.on_failure %q (want one of %s)",
			id, e.OnFailure, joinKinds(KnownEscalationActions()))
	}
	if !e.OnBudgetExceed.Valid() {
		return fmt.Errorf("workclass %q: unknown escalation.on_budget_exceed %q (want one of %s)",
			id, e.OnBudgetExceed, joinKinds(KnownEscalationActions()))
	}
	if !e.OnPolicyDenial.Valid() {
		return fmt.Errorf("workclass %q: unknown escalation.on_policy_denial %q (want one of %s)",
			id, e.OnPolicyDenial, joinKinds(KnownEscalationActions()))
	}
	if e.Channel != "" && (strings.TrimSpace(e.Channel) != e.Channel || hasControlChars(e.Channel)) {
		return fmt.Errorf("workclass %q: invalid escalation.channel %q", id, e.Channel)
	}
	needsTarget := e.OnFailure == EscalationFallbackClass ||
		e.OnBudgetExceed == EscalationFallbackClass ||
		e.OnPolicyDenial == EscalationFallbackClass
	if needsTarget && e.TargetWorkClass == "" {
		return fmt.Errorf("workclass %q: escalation action %q requires escalation.target_workclass", id, EscalationFallbackClass)
	}
	if e.TargetWorkClass != "" && !slugPattern.MatchString(e.TargetWorkClass) {
		return fmt.Errorf("workclass %q: invalid escalation.target_workclass %q", id, e.TargetWorkClass)
	}
	return nil
}

func hasControlChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func joinKinds[T ~string](kinds []T) string {
	quoted := make([]string, len(kinds))
	for i, k := range kinds {
		quoted[i] = fmt.Sprintf("%q", string(k))
	}
	if len(quoted) == 1 {
		return quoted[0]
	}
	return strings.Join(quoted[:len(quoted)-1], ", ") + " or " + quoted[len(quoted)-1]
}
