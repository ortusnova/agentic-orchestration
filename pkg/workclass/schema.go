// Package workclass defines the canonical declarative WorkClass schema,
// embedded generic upstream presets, deployment overlay loader, fail-closed
// case-insensitive union protected_paths boundaries, and pure deterministic
// policy engine shared across control-plane and worker-daemon.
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
	PresetArchProposal         = "arch-proposal"
	PresetAutonomousFeature    = "autonomous-feature"
	PresetOpsTriage            = "ops-triage"
	PresetOpsRepair            = "ops-repair"
	PresetReleaseSteward       = "release-steward"
	PresetSpecSteward          = "spec-steward"
	PresetPlannerSteward       = "planner-steward"
	PresetResearchSpike        = "research-spike"
	PresetUpstreamContribution = "upstream-contribution"
)

// WorkClassProdMutation represents direct production cluster or infrastructure
// mutation; it is unconditionally denied fail-closed for autonomous ops workflows.
const WorkClassProdMutation = "prod-mutation"

// DefaultAdversarialReviewModel is the logical model alias targeted on the
// control-plane LLM gateway when a WorkClass does not override it.
const DefaultAdversarialReviewModel = "review"

// Goal taxonomy WorkClass identifiers recognized alongside the 9 canonical
// presets in goals.yaml plans.
const (
	GoalWorkClassBugfix           = "bugfix"
	GoalWorkClassMaintenance      = "maintenance"
	GoalWorkClassChore            = "chore"
	GoalWorkClassDocs             = "docs"
	GoalWorkClassTest             = "test"
	GoalWorkClassRefactor         = "refactor"
	GoalWorkClassFeature          = "feature"
	GoalWorkClassStory            = "story"
	GoalWorkClassSpecHygiene      = "spec-hygiene"
	GoalWorkClassOps              = "ops"
	GoalWorkClassOpsRemediation   = "ops-remediation"
	GoalWorkClassDependencyUpdate = "dependency-update"
)

// KnownGoalWorkClasses returns every valid WorkClass ID accepted in goals.yaml
// (all 10 canonical presets plus the goal-planning taxonomy classes) in sorted
// order.
func KnownGoalWorkClasses() []string {
	return uniqueSortedStrings(append(BuiltinPresetIDs(),
		GoalWorkClassBugfix,
		GoalWorkClassChore,
		GoalWorkClassDependencyUpdate,
		GoalWorkClassDocs,
		GoalWorkClassFeature,
		GoalWorkClassMaintenance,
		GoalWorkClassOps,
		GoalWorkClassOpsRemediation,
		GoalWorkClassRefactor,
		GoalWorkClassSpecHygiene,
		GoalWorkClassStory,
		GoalWorkClassTest,
	))
}

// IsValidGoalWorkClass reports whether id is a valid goals.yaml WorkClass ID.
func IsValidGoalWorkClass(id string) bool {
	return slices.Contains(KnownGoalWorkClasses(), id)
}

// DefaultAutonomousGoalWorkClasses returns every valid goal WorkClass except
// arch-boundary, arch-proposal (and never prod-mutation), eligible for
// autonomous spawning when autonomy_defaults.allowed_work_classes is not
// explicitly restricted.
func DefaultAutonomousGoalWorkClasses() []string {
	all := KnownGoalWorkClasses()
	out := make([]string, 0, len(all))
	for _, id := range all {
		if id == PresetArchBoundary || id == PresetArchProposal || id == WorkClassProdMutation {
			continue
		}
		out = append(out, id)
	}
	return out
}

// slugPattern validates WorkClass, node, and check identifiers.
var slugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// mandatorySecurityBoundaryPaths are hard-blocked security-boundary glob
// patterns that autonomous workstreams may NEVER mutate or auto-merge without
// explicit arch-boundary approval. Patterns are evaluated case-insensitively.
var mandatorySecurityBoundaryPaths = []string{
	// Auth / RBAC / identity
	"**/auth/**",
	"auth/**",
	"**/*auth*.yaml",
	"**/*auth*.yml",
	"**/*auth*.json",
	"control-plane/internal/auth/**",
	"**/rbac/**",
	"rbac/**",
	"**/pomerium/**",
	"**/oidc/**",
	"**/oauth/**",
	"**/jwt/**",
	// Signing / PKI / trust roots / signed decisions
	"**/signing/**",
	"signing/**",
	"**/*signing*",
	"**/allowed_signers",
	"allowed_signers",
	"**/keys.yaml",
	"keys.yaml",
	"**/keys.yml",
	"keys.yml",
	"**/*cosign*",
	"control-plane/internal/pki/**",
	"openspec/decisions/**",
	"decisions/**/decision.json",
	// NetworkPolicy
	"**/*networkpolicy*",
	"**/*network-policy*",
	"**/*network_policy*",
	"**/networkpolicies/**",
	"**/network-policies/**",
	// Control plane / cp-egress / ao-control / quotas / nono egress gate
	"control-plane/internal/egress/**",
	"control-plane/internal/api/domain/**",
	"control-plane/internal/api/http/**",
	"control-plane/internal/tokens/**",
	"control-plane/internal/filespolicy/**",
	"control-plane/cmd/ao-control/**",
	"control-plane/cmd/cp-egress/**",
	"control-plane/egress/**",
	"**/ao-control/**",
	"**/*ao-control*",
	"**/cp-egress/**",
	"**/*cp-egress*",
	"**/quotas/**",
	"quotas/**",
	"**/*quota*.yaml",
	"**/*quota*.yml",
	"**/*quota*.json",
	".sandbox/egress.yaml",
	".sandbox/egress.yml",
	".sandbox/forge.yaml",
	".sandbox/forge.yml",
	".sandbox/repositories.yaml",
	".sandbox/repositories.yml",
	".sortie/egress.yaml",
	".sortie/egress.yml",
	".sortie/forge.yaml",
	".sortie/forge.yml",
	"control-plane/nono/**",
	"**/nono/**",
	"**/nono-*",
	"**/run-nono*",
	// Shared Go core libraries, AEL architecture guardrails, WorkClass policy definitions
	"pkg/workclass/**",
	"pkg/openspec/**",
	".ael/**",
	".ael/ael.lock",
	".ael/ael.pins",
	"workclasses.*",
	"**/workclasses.*",
	"**/workclass*.json",
	"**/workclass*.yaml",
	"**/workclass*.yml",
	"control-plane/internal/workclass/**",
	// Canonical repository boundaries & CI review/guardrail scripts
	".github/CODEOWNERS",
	".github/scripts/**",
	"BOUNDARIES.md",
	"**/BOUNDARIES.md",
}

// mandatoryProtectedPaths are the hard-invariant protected path globs unioned
// fail-closed onto every WorkClass (security boundaries, CI workflows, and
// production Flux / metal environment definitions). An overlay may add to
// protected_paths, never weaken or remove any mandatory pattern.
var mandatoryProtectedPaths = appendUniqueStrings(
	mandatorySecurityBoundaryPaths,
	[]string{
		".github/workflows/**",
		".forgejo/workflows/**",
		"**/flux-system/**",
		"flux/prod/**",
		"cluster/prod/**",
		"clusters/prod/**",
		"deploy/environments/metal.yml",
		"deploy/environments/metal.yaml",
		"**/environments/metal.yml",
		"**/environments/metal.yaml",
	},
)

// defaultOpsProtectedPaths extends mandatoryProtectedPaths with deployment-agnostic
// production infrastructure, Talos, secrets, ESO, and CNPG manifest globs for
// autonomous ops-repair workflows.
var defaultOpsProtectedPaths = appendUniqueStrings(
	[]string{
		"deploy/environments/metal.yml",
		"deploy/environments/metal.yaml",
		"**/environments/metal.yml",
		"**/environments/metal.yaml",
		"deploy/environments/prod*.yml",
		"deploy/environments/prod*.yaml",
		"deploy/environments/*prod*",
		"talos/**",
		"secrets/**",
		"**/secrets/**",
		"**/*secret*.yaml",
		"**/*secret*.yml",
		"**/*secret*.json",
		"cluster/prod/**",
		"clusters/prod/**",
		"flux/prod/**",
		"**/flux-system/**",
		"k8s/prod/**",
		"manifests/prod/**",
		"terraform/prod/**",
		".github/workflows/**",
		".forgejo/workflows/**",
		"**/eso/**",
		"**/cnpg/**",
	},
	mandatoryProtectedPaths,
)

// hardBlockedSecurityComponents lists security-boundary component/image tokens
// that automated release promotion must unconditionally escalate to humans.
var hardBlockedSecurityComponents = []string{
	"ao-control",
	"cp-egress",
	"quota",
	"nono",
	"auth",
	"rbac",
	"pki",
	"signing",
	"networkpolicy",
	"network-policy",
	"workclass",
}

// nonProposableSecurityPaths lists core security-root globs that MUST NEVER be
// opted into scope.proposal_paths by any overlay or WorkClass. They cover CI
// workflows/scripts, WorkClass policy definitions, signing keys/roots,
// credential vaults/egress, auth/RBAC, and production Flux/metal pins.
var nonProposableSecurityPaths = []string{
	// CI workflows, CODEOWNERS, and enforcement scripts
	".github/workflows/**",
	".github/CODEOWNERS",
	".github/scripts/**",
	".forgejo/workflows/**",
	// WorkClass policy definitions
	"pkg/workclass/**",
	"workclasses.*",
	"**/workclasses.*",
	"**/workclass*.json",
	"**/workclass*.yaml",
	"**/workclass*.yml",
	"control-plane/internal/workclass/**",
	// Signing / PKI / keys / trust roots
	"**/signing/**",
	"signing/**",
	"**/*signing*",
	"**/allowed_signers",
	"allowed_signers",
	"**/keys.yaml",
	"keys.yaml",
	"**/keys.yml",
	"keys.yml",
	"**/*cosign*",
	"control-plane/internal/pki/**",
	"openspec/decisions/**",
	"decisions/**/decision.json",
	// Credential vaults, egress gate, and control-plane security core
	"**/nono/**",
	"control-plane/nono/**",
	"**/nono-*",
	"**/run-nono*",
	"control-plane/internal/egress/**",
	"control-plane/cmd/ao-control/**",
	"control-plane/cmd/cp-egress/**",
	"control-plane/egress/**",
	"**/ao-control/**",
	"**/cp-egress/**",
	".sandbox/egress.yaml",
	".sandbox/egress.yml",
	".sandbox/forge.yaml",
	".sandbox/forge.yml",
	// Auth / RBAC / identity
	"**/auth/**",
	"auth/**",
	"**/rbac/**",
	"rbac/**",
	"**/pomerium/**",
	"**/oidc/**",
	"**/oauth/**",
	"**/jwt/**",
	"control-plane/internal/auth/**",
	"control-plane/internal/api/http/**",
	"control-plane/internal/tokens/**",
	"control-plane/internal/filespolicy/**",
	// Prod Flux / metal pins
	"flux/prod/**",
	"**/flux-system/**",
	"cluster/prod/**",
	"clusters/prod/**",
	"deploy/environments/metal.yml",
	"deploy/environments/metal.yaml",
	"**/environments/metal.yml",
	"**/environments/metal.yaml",
}

// nonProposableSentinelPaths are concrete representative paths across every
// non-proposable security root so overly broad proposal_paths wildcards (such
// as "**", "*", ".github/**", "control-plane/**", "pkg/**", "**/*.yml") are
// caught and rejected fail-closed at config load time.
var nonProposableSentinelPaths = []string{
	".github/workflows/ci.yml",
	".github/CODEOWNERS",
	".github/scripts/gate.py",
	".forgejo/workflows/ci.yml",
	"pkg/workclass/schema.go",
	"workclasses.json",
	"config/workclasses.json",
	"config/workclass-override.yaml",
	"config/workclass-override.yml",
	"control-plane/internal/workclass/policy.go",
	"signing/root.pub",
	"ops/signing/key.pem",
	"allowed_signers",
	"ops/allowed_signers",
	"keys.yaml",
	"ops/keys.yaml",
	"keys.yml",
	"release/cosign.pub",
	"control-plane/internal/pki/ca.go",
	"openspec/decisions/d1.yaml",
	"decisions/a/decision.json",
	"control-plane/nono/config.json",
	"deploy/nono/profile.json",
	"deploy/nono-config.json",
	"deploy/run-nono.sh",
	"control-plane/internal/egress/egress.go",
	"control-plane/cmd/ao-control/main.go",
	"control-plane/cmd/cp-egress/main.go",
	"control-plane/egress/policy.json",
	".sandbox/egress.yaml",
	".sandbox/egress.yml",
	".sandbox/forge.yaml",
	".sandbox/forge.yml",
	"auth/middleware.go",
	"internal/auth/oidc.go",
	"rbac/roles.go",
	"internal/rbac/roles.go",
	"deploy/pomerium/config.yaml",
	"internal/oidc/client.go",
	"internal/oauth/token.go",
	"internal/jwt/verify.go",
	"control-plane/internal/auth/auth.go",
	"control-plane/internal/api/http/auth.go",
	"control-plane/internal/tokens/tokens.go",
	"control-plane/internal/filespolicy/policy.go",
	"flux/prod/kustomization.yaml",
	"clusters/prod/flux-system/gotk-sync.yaml",
	"cluster/prod/apps.yaml",
	"deploy/environments/metal.yml",
	"deploy/environments/metal.yaml",
	"ops/environments/metal.yml",
	"ops/environments/metal.yaml",
}

// NonProposableSecurityPaths returns a copy of the core security-root globs
// that scope.proposal_paths may never match or overlap.
func NonProposableSecurityPaths() []string {
	return slices.Clone(nonProposableSecurityPaths)
}

// proposalGlobOverlapsSecurityRoot reports whether pat matches or overlaps any
// non-proposable core security root (including broad wildcards like "**",
// ".github/**", "control-plane/**", or narrow sub-paths inside security roots).
func proposalGlobOverlapsSecurityRoot(pat string) (string, bool) {
	for _, sentinel := range nonProposableSentinelPaths {
		if matchCanonicalGlob(pat, sentinel) {
			return fmt.Sprintf("overlaps non-proposable security root %q", sentinel), true
		}
	}
	// Reverse check: test concrete probe paths synthesized from pat itself
	// against every nonProposableSecurityPaths pattern to catch narrow
	// sub-patterns (e.g. ".github/workflows/custom.yml" or "auth/sub/*.go").
	trimmed := strings.TrimSuffix(strings.TrimSuffix(pat, "/**"), "/*")
	trimmed = strings.ReplaceAll(trimmed, "**", "sub")
	trimmed = strings.ReplaceAll(trimmed, "*", "probe")
	trimmed = strings.ReplaceAll(trimmed, "?", "x")
	probes := []string{trimmed}
	if trimmed != "" && !strings.HasSuffix(trimmed, "/") {
		probes = append(probes, trimmed+"/probe.txt")
	}
	for _, rawProbe := range probes {
		canon, err := CanonicalizePath(rawProbe)
		if err != nil {
			continue
		}
		if secPat, matched := firstMatchingProtectedPath(nonProposableSecurityPaths, canon); matched {
			return fmt.Sprintf("matches non-proposable security root pattern %q", secPat), true
		}
	}
	return "", false
}

// MandatorySecurityBoundaryPaths returns a copy of the hard-blocked security
// boundary globs evaluated case-insensitively across every policy check.
func MandatorySecurityBoundaryPaths() []string {
	return slices.Clone(mandatorySecurityBoundaryPaths)
}

// MandatoryProtectedPaths returns a copy of the hard-invariant protected path
// patterns unioned fail-closed onto every WorkClass.
func MandatoryProtectedPaths() []string {
	return slices.Clone(mandatoryProtectedPaths)
}

// DefaultOpsProtectedPaths returns a copy of the deployment-agnostic baseline
// protected_paths globs enforced on autonomous ops-repair workflows.
func DefaultOpsProtectedPaths() []string {
	return slices.Clone(defaultOpsProtectedPaths)
}

// HardBlockedSecurityComponents returns a copy of the security-boundary
// component identifiers that automated promotion must never auto-promote.
func HardBlockedSecurityComponents() []string {
	return slices.Clone(hardBlockedSecurityComponents)
}

func isMandatoryProtectedPath(pat string) bool {
	for _, req := range mandatoryProtectedPaths {
		if strings.EqualFold(req, pat) {
			return true
		}
	}
	return false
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
	GateAutoMergeMain  GatePolicy = "auto_merge_main"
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
		GateAutoMergeMain,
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

// IsAutoMerge reports whether g permits autonomous PR merging (auto_merge or
// auto_merge_main).
func (g GatePolicy) IsAutoMerge() bool {
	return g == GateAutoMerge || g == GateAutoMergeMain
}

// Gates configures the admission (pre_execute) and delivery (ship) gates of a WorkClass.
type Gates struct {
	PreExecute GatePolicy `json:"pre_execute"`
	Ship       GatePolicy `json:"ship"`
}

// VerificationBar declares the verification checks required before shipping.
type VerificationBar struct {
	RequireTests             bool     `json:"require_tests,omitempty"`
	RequireLint              bool     `json:"require_lint,omitempty"`
	RequireCI                bool     `json:"require_ci,omitempty"`
	RequireCriteriaReview    bool     `json:"require_criteria_review,omitempty"`
	RequireAdversarialReview bool     `json:"require_adversarial_review,omitempty"`
	AdversarialReviewAlias   string   `json:"adversarial_review_alias,omitempty"`
	RequireLiveProof         bool     `json:"require_live_proof,omitempty"`
	RequireDevVMProof        bool     `json:"require_dev_vm_proof,omitempty"`
	RequiredChecks           []string `json:"required_checks,omitempty"`
	MaxReworkAttempts        int      `json:"max_rework_attempts,omitempty"`
}

// HasRequirements reports whether at least one verification requirement is enabled.
func (v VerificationBar) HasRequirements() bool {
	return v.RequireTests || v.RequireLint || v.RequireCI ||
		v.RequireCriteriaReview || v.RequireAdversarialReview ||
		v.RequireLiveProof || v.RequireDevVMProof || len(v.RequiredChecks) > 0
}

// Scope constrains which repositories and paths a WorkClass may affect.
type Scope struct {
	Repos          []string `json:"repos,omitempty"`
	ProtectedPaths []string `json:"protected_paths,omitempty"`
	// ProposalPaths optionally opts specific boundary-specification globs into
	// non-auto-mergeable Stage 1 human-review PRs (e.g. architecture specs,
	// protobuf/OpenAPI schemas, ADRs). Overlays may never include or overlap
	// any non-proposable core security root.
	ProposalPaths []string `json:"proposal_paths,omitempty"`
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
// and concurrency for a WorkClass. All bounds must be strictly positive in
// catalog definitions.
type Budget struct {
	MaxUSD        float64  `json:"max_usd,omitempty"`
	MaxWallClock  Duration `json:"max_wall_clock,omitempty"`
	MaxRetries    int      `json:"max_retries,omitempty"`
	MaxOpenPRs    int      `json:"max_open_prs,omitempty"`
	MaxSpawnDepth int      `json:"max_spawn_depth,omitempty"`
	Concurrency   int      `json:"concurrency,omitempty"`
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
	OnFailure       EscalationAction `json:"on_failure,omitempty"`
	OnBudgetExceed  EscalationAction `json:"on_budget_exceed,omitempty"`
	OnPolicyDenial  EscalationAction `json:"on_policy_denial,omitempty"`
	Channel         string           `json:"channel,omitempty"`
	TargetWorkClass string           `json:"target_workclass,omitempty"`
}

// WorkClass is the declarative policy specification for one autonomous work class.
type WorkClass struct {
	ID                 string             `json:"id"`
	Description        string             `json:"description,omitempty"`
	DeliverableAdapter DeliverableAdapter `json:"deliverable_adapter,omitempty"`
	Triggers           []Trigger          `json:"triggers,omitempty"`
	Lifecycle          []LifecycleStage   `json:"lifecycle,omitempty"`
	Gates              Gates              `json:"gates"`
	VerificationBar    VerificationBar    `json:"verification_bar"`
	Scope              Scope              `json:"scope"`
	Budget             Budget             `json:"budget,omitempty"`
	Escalation         Escalation         `json:"escalation,omitempty"`
}

// Clone returns a deep copy of w so callers cannot mutate catalog state.
func (w WorkClass) Clone() WorkClass {
	w.Triggers = slices.Clone(w.Triggers)
	w.Lifecycle = slices.Clone(w.Lifecycle)
	w.VerificationBar.RequiredChecks = slices.Clone(w.VerificationBar.RequiredChecks)
	w.Scope.Repos = slices.Clone(w.Scope.Repos)
	w.Scope.ProtectedPaths = slices.Clone(w.Scope.ProtectedPaths)
	w.Scope.ProposalPaths = slices.Clone(w.Scope.ProposalPaths)
	return w
}

// RequiresAdversarialReview reports whether w requires the cross-model
// adversarial_review stage in verify_gate. Auto-merge ship policies always
// require adversarial review fail-closed.
func (w WorkClass) RequiresAdversarialReview() bool {
	if w.VerificationBar.RequireAdversarialReview || w.Gates.Ship.IsAutoMerge() {
		return true
	}
	return slices.Contains(w.VerificationBar.RequiredChecks, "adversarial_review")
}

// RequiresDevVMProof reports whether w requires a dev/VM live proof.
func (w WorkClass) RequiresDevVMProof() bool {
	if w.VerificationBar.RequireLiveProof || w.VerificationBar.RequireDevVMProof {
		return true
	}
	for _, ch := range w.VerificationBar.RequiredChecks {
		switch ch {
		case "live_proof", "dev_proof", "vm_proof", "dev_vm_proof":
			return true
		}
	}
	return false
}

// AdversarialReviewModelAlias returns the configured logical model alias for
// adversarial review, defaulting to DefaultAdversarialReviewModel ("review").
func (w WorkClass) AdversarialReviewModelAlias() string {
	alias := strings.TrimSpace(w.VerificationBar.AdversarialReviewAlias)
	if alias == "" {
		return DefaultAdversarialReviewModel
	}
	return alias
}

// PlanningStoreConfig configures the Git-backed planning store bound by a
// deployment overlay (e.g. OpenSpec specs/breakdowns in Git).
type PlanningStoreConfig struct {
	Repo                 string `json:"repo"`
	Branch               string `json:"branch,omitempty"`
	SpecsPath            string `json:"specs_path,omitempty"`
	RequireSignedCommits bool   `json:"require_signed_commits"`
	AllowedSignersFile   string `json:"allowed_signers_file,omitempty"`
}

// Catalog holds the validated, immutable set of resolved WorkClasses together
// with any node-level metadata, global protected_paths, and planning store
// binding from the overlay.
type Catalog struct {
	version              string
	node                 string
	planningStore        *PlanningStoreConfig
	globalProtectedPaths []string
	classes              map[string]WorkClass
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

// AllProtectedPaths returns the sorted, deduplicated union of mandatory
// protected paths, global overlay protected_paths, and every WorkClass's
// scope.protected_paths in c. When c is nil, it still returns
// MandatoryProtectedPaths() fail-closed.
func (c *Catalog) AllProtectedPaths() []string {
	out := MandatoryProtectedPaths()
	if c != nil {
		out = append(out, c.globalProtectedPaths...)
		for _, id := range c.IDs() {
			out = append(out, c.classes[id].Scope.ProtectedPaths...)
		}
	}
	return uniqueSortedStrings(out)
}

// Validate checks every schema, enum, glob, budget, escalation, and
// hard-invariant constraint on a catalog WorkClass, failing closed on any
// violation.
func (w WorkClass) Validate() error {
	if err := w.validateCore(true); err != nil {
		return err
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
	if err := validateBudget(w.ID, w.Budget); err != nil {
		return err
	}
	if err := validateEscalation(w.ID, w.Escalation, true); err != nil {
		return err
	}
	return nil
}

// ValidatePolicy validates an inline WorkClass policy carried by an execution
// payload (where catalog-only fields like triggers, lifecycle, or budget caps
// may be omitted), while enforcing all gate, arch-boundary, verification_bar,
// scope/glob, and non-negative budget invariants fail-closed.
func (w WorkClass) ValidatePolicy() error {
	if err := w.validateCore(false); err != nil {
		return err
	}
	if err := validateOptionalBudget(w.ID, w.Budget); err != nil {
		return err
	}
	if err := validateEscalation(w.ID, w.Escalation, false); err != nil {
		return err
	}
	return nil
}

func (w WorkClass) validateCore(requireAdapter bool) error {
	if !slugPattern.MatchString(w.ID) {
		return fmt.Errorf("workclass: invalid id %q: must match %s", w.ID, slugPattern.String())
	}
	if requireAdapter || w.DeliverableAdapter != "" {
		if !w.DeliverableAdapter.Valid() {
			return fmt.Errorf("workclass %q: unknown deliverable_adapter %q (want one of %s)",
				w.ID, w.DeliverableAdapter, joinKinds(KnownAdapters()))
		}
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
	if w.ID == PresetArchProposal || len(w.Scope.ProposalPaths) > 0 {
		if w.Gates.Ship.IsAutoMerge() {
			return fmt.Errorf("workclass %q: hard invariant violation: ship gate %q forbids auto-merge when %s or scope.proposal_paths is configured",
				w.ID, w.Gates.Ship, PresetArchProposal)
		}
	}
	if err := validateVerificationBar(w.ID, w.VerificationBar); err != nil {
		return err
	}
	if err := validateScope(w.ID, w.Scope); err != nil {
		return err
	}
	return nil
}

func validateVerificationBar(id string, v VerificationBar) error {
	if v.MaxReworkAttempts < 0 {
		return fmt.Errorf("workclass %q: verification_bar.max_rework_attempts must be >= 0 (got %d)", id, v.MaxReworkAttempts)
	}
	if alias := v.AdversarialReviewAlias; alias != "" && (strings.TrimSpace(alias) != alias || hasControlChars(alias)) {
		return fmt.Errorf("workclass %q: invalid verification_bar.adversarial_review_alias %q", id, alias)
	}
	seenChecks := make(map[string]bool, len(v.RequiredChecks))
	for _, ch := range v.RequiredChecks {
		if strings.TrimSpace(ch) == "" || strings.TrimSpace(ch) != ch || hasControlChars(ch) {
			return fmt.Errorf("workclass %q: invalid required check name %q", id, ch)
		}
		if seenChecks[ch] {
			return fmt.Errorf("workclass %q: duplicate required check %q", id, ch)
		}
		seenChecks[ch] = true
	}
	return nil
}

// validateScope validates repo bindings and glob syntax on sc. Overlays are
// never forced to repeat mandatoryProtectedPaths verbatim because every catalog
// load and policy evaluation unions MandatoryProtectedPaths() fail-closed.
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
	for _, pat := range sc.ProtectedPaths {
		if err := ValidateGlob(pat); err != nil {
			return fmt.Errorf("workclass %q: invalid protected_paths glob %q: %w", id, pat, err)
		}
	}
	for _, pat := range sc.ProposalPaths {
		if err := ValidateGlob(pat); err != nil {
			return fmt.Errorf("workclass %q: invalid proposal_paths glob %q: %w", id, pat, err)
		}
		if reason, overlaps := proposalGlobOverlapsSecurityRoot(pat); overlaps {
			return fmt.Errorf("workclass %q: hard invariant violation: proposal_paths glob %q %s", id, pat, reason)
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

func validateOptionalBudget(id string, b Budget) error {
	if math.IsNaN(b.MaxUSD) || math.IsInf(b.MaxUSD, 0) || b.MaxUSD < 0 {
		return fmt.Errorf("workclass %q: budget.max_usd must be finite and >= 0 (got %v)", id, b.MaxUSD)
	}
	if b.MaxWallClock.Duration() < 0 {
		return fmt.Errorf("workclass %q: budget.max_wall_clock must be >= 0 (got %s)", id, b.MaxWallClock.Duration())
	}
	if b.MaxRetries < 0 {
		return fmt.Errorf("workclass %q: budget.max_retries must be >= 0 (got %d)", id, b.MaxRetries)
	}
	if b.MaxOpenPRs < 0 {
		return fmt.Errorf("workclass %q: budget.max_open_prs must be >= 0 (got %d)", id, b.MaxOpenPRs)
	}
	if b.MaxSpawnDepth < 0 {
		return fmt.Errorf("workclass %q: budget.max_spawn_depth must be >= 0 (got %d)", id, b.MaxSpawnDepth)
	}
	if b.Concurrency < 0 {
		return fmt.Errorf("workclass %q: budget.concurrency must be >= 0 (got %d)", id, b.Concurrency)
	}
	return nil
}

func validateEscalation(id string, e Escalation, required bool) error {
	if (required || e.OnFailure != "") && !e.OnFailure.Valid() {
		return fmt.Errorf("workclass %q: unknown escalation.on_failure %q (want one of %s)",
			id, e.OnFailure, joinKinds(KnownEscalationActions()))
	}
	if (required || e.OnBudgetExceed != "") && !e.OnBudgetExceed.Valid() {
		return fmt.Errorf("workclass %q: unknown escalation.on_budget_exceed %q (want one of %s)",
			id, e.OnBudgetExceed, joinKinds(KnownEscalationActions()))
	}
	if (required || e.OnPolicyDenial != "") && !e.OnPolicyDenial.Valid() {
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
