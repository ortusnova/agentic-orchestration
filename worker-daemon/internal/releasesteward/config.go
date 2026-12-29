// Package releasesteward implements the generic release-steward Hatchet
// workflow (autonomous-ops-and-steward-loops, design D3).
//
// It watches merged main builds (pr.merged), batches verified builds across a
// configurable window (or immediately on urgent ops-repair fixes), verifies
// signed image digests in zot and required dev/ENV=vm checks, opens or updates
// a single batched fleet promotion PR with a Markdown proof bundle, pauses on
// the human Flux approval gate (never auto-merging prod fleet manifests in v1),
// and monitors post-rollout health through openobserve-ro to automatically open
// a clean rollback PR and urgent escalation on regression.
//
// Zero repository names or environment-specific identifiers are hardcoded in
// this package; every repository, registry, manifest path, check name, and
// query is supplied by deployment configuration and MCP state.
package releasesteward

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Default workflow and policy identifiers (all non-repo-specific).
const (
	DefaultWorkflowName            = "release-steward"
	DefaultEventTrigger            = "pr.merged"
	DefaultFleetBaseBranch         = "main"
	DefaultPromotionBranchPrefix   = "release-steward/promote-"
	DefaultRollbackBranchPrefix    = "release-steward/rollback-"
	DefaultBatchWindow             = 15 * time.Minute
	DefaultMaxBatchSize            = 25
	DefaultSoakDuration            = 15 * time.Minute
	DefaultSoakPollInterval        = 30 * time.Second
	DefaultMaxErrorRatePct         = 5.0
	DefaultMaxCrashLoopPods        = 1
	DefaultMaxNotReadyPods         = 1
	DefaultMaxActiveAlerts         = 1
	DefaultConsecutiveBreaches     = 1
	DefaultCorrelatedEvidenceLimit = 25
	DefaultCanaryPolicyID          = "g4-low-risk-canary-prod-autopromote"
)

// DefaultRequiredChecks are the default verification checks required before
// promoting a merged build into production.
var DefaultRequiredChecks = []string{"dev", "ENV=vm"}

// DefaultUrgentLabels are PR labels that activate the urgent fast-path
// bypassing the batch window wait.
var DefaultUrgentLabels = []string{"urgent", "ops-repair"}

// DefaultUrgentSources are originating workflow names that activate the urgent
// fast-path bypassing the batch window wait.
var DefaultUrgentSources = []string{"ops-repair"}

var (
	repoPattern      = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)
	digestPattern    = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	componentPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
)

// Config drives the generic release-steward Hatchet workflow from deployment
// configuration. It holds no credentials: MCP and registry auth use TokenFile
// paths read on each request.
type Config struct {
	// WorkflowName is the Hatchet workflow name. Default: "release-steward".
	WorkflowName string `json:"workflow_name,omitempty"`
	// DeployEnv is the Hatchet worker/tenant environment ("prod", "dev", etc.).
	DeployEnv string `json:"deploy_env"`
	// TenantID optionally scopes scheduled cron runs to a Control Plane tenant.
	TenantID string `json:"tenant_id,omitempty"`
	// TargetEnvironment names the target rollout environment (e.g. "metal-prod").
	TargetEnvironment string `json:"target_environment"`
	// EventTrigger is the Hatchet event key that starts or wakes batching.
	// Default: "pr.merged".
	EventTrigger string `json:"event_trigger,omitempty"`
	// CronTrigger optionally adds a periodic sweep expression for batch flushes.
	CronTrigger string `json:"cron_trigger,omitempty"`

	// Fleet configures the target GitOps fleet repository where promotion and
	// rollback PRs are opened. Zero repository names are defaulted.
	Fleet FleetConfig `json:"fleet"`
	// Zot configures the OCI registry used to verify signed image digests.
	Zot ZotConfig `json:"zot"`
	// FactoryState configures the factory-state MCP endpoint.
	FactoryState MCPEndpoint `json:"factory_state,omitempty"`
	// OpenObserve configures the read-only openobserve-ro MCP endpoint.
	OpenObserve MCPEndpoint `json:"openobserve,omitempty"`

	// Artifacts maps source repositories/images to fleet manifest paths and
	// component identifiers.
	Artifacts []ArtifactRule `json:"artifacts,omitempty"`

	// BatchWindow is how long non-urgent merged builds wait to coalesce into a
	// single promotion PR. Default: 15m.
	BatchWindow time.Duration `json:"batch_window,omitempty"`
	// MaxBatchSize flushes a batch early once this many verified builds queue.
	// Default: 25.
	MaxBatchSize int `json:"max_batch_size,omitempty"`
	// StrictBatch refuses the entire batch if any pending build fails digest,
	// signature, or check verification. When false (default), invalid builds
	// are refused individually and excluded from the promotion PR, and the
	// batch is refused if zero verified builds remain.
	StrictBatch bool `json:"strict_batch,omitempty"`

	// RequireSignedDigests enforces Forgejo/BuildKit signature verification in
	// zot for every promoted digest. Nil defaults to true (fail closed).
	RequireSignedDigests *bool `json:"require_signed_digests,omitempty"`
	// RequiredChecks lists check names (e.g. "dev", "ENV=vm") that must pass
	// for each merged commit before promotion. Empty defaults to
	// DefaultRequiredChecks.
	RequiredChecks []string `json:"required_checks,omitempty"`

	// UrgentLabels are PR labels that bypass the batch wait window.
	// Empty defaults to DefaultUrgentLabels.
	UrgentLabels []string `json:"urgent_labels,omitempty"`
	// UrgentSources are source workflow identifiers (e.g. "ops-repair") that
	// bypass the batch wait window. Empty defaults to DefaultUrgentSources.
	UrgentSources []string `json:"urgent_sources,omitempty"`

	// CanaryAutoPromote is the disabled-by-default policy extension point for
	// the documented low-risk canary follow-up
	// (g4-low-risk-canary-prod-autopromote). In v1 this remains disabled and
	// metal prod promotions always pause on the human Flux approval gate.
	CanaryAutoPromote CanaryAutoPromotePolicy `json:"canary_auto_promote,omitempty"`

	// Soak configures the post-rollout OpenObserve soak watch and automatic
	// rollback triggers.
	Soak SoakConfig `json:"soak,omitempty"`
}

// FleetConfig names the GitOps fleet repository and branch conventions.
type FleetConfig struct {
	// Repository is the owner/repo slug of the GitOps fleet repository.
	Repository string `json:"repository"`
	// BaseBranch is the Flux-tracked branch (default: "main").
	BaseBranch string `json:"base_branch,omitempty"`
	// PromotionBranchPrefix prefixes batched promotion branches.
	PromotionBranchPrefix string `json:"promotion_branch_prefix,omitempty"`
	// RollbackBranchPrefix prefixes automated rollback branches.
	RollbackBranchPrefix string `json:"rollback_branch_prefix,omitempty"`
	// PromotionLabels are attached to promotion PRs.
	PromotionLabels []string `json:"promotion_labels,omitempty"`
	// RollbackLabels are attached to rollback PRs.
	RollbackLabels []string `json:"rollback_labels,omitempty"`
	// SCM optionally configures the fleet SCM MCP endpoint used by
	// NewFromConfig/NewFromConfigFile when constructing a live workflow.
	SCM MCPEndpoint `json:"scm,omitempty"`
}

// ZotConfig configures the zot OCI registry checked for signed image digests.
type ZotConfig struct {
	// BaseURL is the zot registry HTTP(S) base URL when using HTTPZotClient.
	BaseURL string `json:"base_url,omitempty"`
	// RegistryHost is the expected registry host prefix (e.g. "zot.example.internal").
	RegistryHost string `json:"registry_host,omitempty"`
	// TokenFile is an optional absolute path to a bearer/registry token file.
	TokenFile string `json:"token_file,omitempty"`
	// AllowedSigners optionally restricts accepted Forgejo/BuildKit signer identities.
	AllowedSigners []string `json:"allowed_signers,omitempty"`
}

// MCPEndpoint configures a Streamable HTTP MCP server endpoint.
type MCPEndpoint struct {
	// URL is the absolute http/https MCP JSON-RPC endpoint URL.
	URL string `json:"url,omitempty"`
	// TokenFile is an optional absolute path to a bearer token read per call.
	TokenFile string `json:"token_file,omitempty"`
	// IdentityHeader optionally overrides the worker identity HTTP header name
	// (defaults to X-AO-Worker-Identity when WorkerID is non-empty).
	IdentityHeader string `json:"identity_header,omitempty"`
	// WorkerID optionally identifies the calling worker for /mcp/ro/* endpoints.
	WorkerID string `json:"worker_id,omitempty"`
	// Timeout bounds one MCP tool call. Default: 30s.
	Timeout time.Duration `json:"timeout,omitempty"`
}

// ArtifactRule maps a source repository image to a pinned manifest entry in
// the GitOps fleet repository.
type ArtifactRule struct {
	// Component is the logical component/service name pinned in the fleet repo.
	Component string `json:"component"`
	// SourceRepo is the owner/repo slug that builds this image.
	SourceRepo string `json:"source_repo"`
	// Image is the OCI image repository (without tag or digest).
	Image string `json:"image"`
	// ManifestPath is the relative path in the fleet repository pinning this digest.
	ManifestPath string `json:"manifest_path"`
	// RegistryHost optionally overrides Zot.RegistryHost for this artifact.
	RegistryHost string `json:"registry_host,omitempty"`
	// RequiredChecks optionally overrides Config.RequiredChecks for this artifact.
	RequiredChecks []string `json:"required_checks,omitempty"`
	// RequireSigned optionally overrides Config.RequireSignedDigests for this artifact.
	RequireSigned *bool `json:"require_signed,omitempty"`
}

// CanaryAutoPromotePolicy is the disabled-by-default policy extension point
// for g4-low-risk-canary-prod-autopromote.
//
// Enabled defaults to false: metal prod rollouts always pause on the human Flux
// approval gate unless explicitly opted in, and security-boundary /
// workclasses.json protected_paths mutations remain strictly hard-blocked with
// ErrHumanWait regardless of Enabled.
type CanaryAutoPromotePolicy struct {
	// Enabled defaults to false.
	Enabled bool `json:"enabled"`
	// PolicyID identifies the governing policy (default: "g4-low-risk-canary-prod-autopromote").
	PolicyID string `json:"policy_id,omitempty"`
	// AllowedComponents restricts which low-risk canary components may be evaluated.
	AllowedComponents []string `json:"allowed_components,omitempty"`
	// AllowedEnvironments optionally restricts which target environments are
	// eligible for low-risk canary auto-promotion.
	AllowedEnvironments []string `json:"allowed_environments,omitempty"`
	// MaxBlastRadius bounds the maximum blast radius (pinned components)
	// eligible for canary auto-promotion.
	MaxBlastRadius int `json:"max_blast_radius,omitempty"`
	// RequireCleanCanarySoak requires a verified canary soak prior to promotion.
	RequireCleanCanarySoak bool `json:"require_clean_canary_soak,omitempty"`
	// RequireDevVMChecks enforces passing "dev" and "ENV=vm" checks before
	// low-risk auto-promotion. Nil defaults to true (fail-closed).
	RequireDevVMChecks *bool `json:"require_dev_vm_checks,omitempty"`
	// RequireSignedDigests enforces verified zot signatures on every pin.
	// Nil defaults to true (fail-closed).
	RequireSignedDigests *bool `json:"require_signed_digests,omitempty"`
	// ProtectedPaths carries additional workclasses.json protected_paths globs
	// hard-blocked alongside mandatory security boundaries.
	ProtectedPaths []string `json:"protected_paths,omitempty"`
	// Cooldown is the minimum per-fingerprint cooldown between low-risk
	// canary auto-promotions.
	Cooldown time.Duration `json:"cooldown,omitempty"`
	// AntiThrashWindow bounds the rolling window for MaxAttemptsPerWindow.
	AntiThrashWindow time.Duration `json:"anti_thrash_window,omitempty"`
	// MaxAttemptsPerWindow bounds auto-promotions per fingerprint in AntiThrashWindow.
	MaxAttemptsPerWindow int `json:"max_attempts_per_window,omitempty"`
}

// RequireDevVM reports whether p requires passing dev/ENV=vm checks (default: true).
func (p CanaryAutoPromotePolicy) RequireDevVM() bool {
	if p.RequireDevVMChecks == nil {
		return true
	}
	return *p.RequireDevVMChecks
}

// RequireSignatures reports whether p requires signed digests (default: true).
func (p CanaryAutoPromotePolicy) RequireSignatures() bool {
	if p.RequireSignedDigests == nil {
		return true
	}
	return *p.RequireSignedDigests
}

// UnmarshalJSON accepts Go duration strings (e.g. "15m", "1h") or integer
// nanoseconds for Cooldown and AntiThrashWindow.
func (p *CanaryAutoPromotePolicy) UnmarshalJSON(data []byte) error {
	type alias CanaryAutoPromotePolicy
	aux := struct {
		*alias
		Cooldown         json.RawMessage `json:"cooldown,omitempty"`
		AntiThrashWindow json.RawMessage `json:"anti_thrash_window,omitempty"`
	}{alias: (*alias)(p)}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&aux); err != nil {
		return err
	}
	if len(aux.Cooldown) > 0 {
		d, err := parseJSONDuration(aux.Cooldown)
		if err != nil {
			return fmt.Errorf("release-steward: canary_auto_promote.cooldown: %w", err)
		}
		p.Cooldown = d
	}
	if len(aux.AntiThrashWindow) > 0 {
		d, err := parseJSONDuration(aux.AntiThrashWindow)
		if err != nil {
			return fmt.Errorf("release-steward: canary_auto_promote.anti_thrash_window: %w", err)
		}
		p.AntiThrashWindow = d
	}
	return nil
}

// PromotionPolicyRequest provides the context needed by a
// CanaryAutoPromoteEvaluator.
type PromotionPolicyRequest struct {
	DeployEnv         string                   `json:"deploy_env"`
	TargetEnvironment string                   `json:"target_environment"`
	PromotionID       string                   `json:"promotion_id,omitempty"`
	Fingerprint       string                   `json:"fingerprint,omitempty"`
	Policy            CanaryAutoPromotePolicy  `json:"policy"`
	Pins              []DigestPin              `json:"pins"`
	CheckResults      map[string][]CheckResult `json:"check_results,omitempty"`
	CanarySoakPassed  bool                     `json:"canary_soak_passed,omitempty"`
	Urgent            bool                     `json:"urgent"`
}

// PromotionPolicyDecision is the output of evaluating whether a staged
// promotion PR must pause on the human Flux approval gate.
type PromotionPolicyDecision struct {
	PolicyID         string   `json:"policy_id"`
	AllowAutoPromote bool     `json:"allow_auto_promote"`
	RequireHumanGate bool     `json:"require_human_gate"`
	HardBlocked      bool     `json:"hard_blocked,omitempty"`
	BlockedPaths     []string `json:"blocked_paths,omitempty"`
	MatchedRules     []string `json:"matched_rules,omitempty"`
	Reason           string   `json:"reason"`
}

// CanaryAutoPromoteEvaluator is the pluggable extension point for
// g4-low-risk-canary-prod-autopromote. The default v1 implementation
// (V1HumanGatePolicy) always enforces the human Flux approval gate.
type CanaryAutoPromoteEvaluator interface {
	Evaluate(ctx context.Context, req PromotionPolicyRequest) (PromotionPolicyDecision, error)
}

// V1HumanGatePolicy is the default v1 policy: it never auto-merges metal prod
// fleet manifests and always pauses on the human Flux approval gate while
// preserving the g4-low-risk-canary-prod-autopromote extension contract.
type V1HumanGatePolicy struct{}

// Evaluate implements CanaryAutoPromoteEvaluator.
func (V1HumanGatePolicy) Evaluate(_ context.Context, req PromotionPolicyRequest) (PromotionPolicyDecision, error) {
	policyID := req.Policy.PolicyID
	if policyID == "" {
		policyID = DefaultCanaryPolicyID
	}
	reason := fmt.Sprintf("v1 policy enforces human Flux approval gate before %s rollout (%s disabled)", req.TargetEnvironment, policyID)
	if req.Policy.Enabled {
		reason = fmt.Sprintf("v1 human gate override: metal prod fleet manifests never auto-merge in v1 (%s reserved for low-risk canary follow-up)", policyID)
	}
	return PromotionPolicyDecision{
		PolicyID:         policyID,
		AllowAutoPromote: false,
		RequireHumanGate: true,
		Reason:           reason,
	}, nil
}

// SoakConfig configures the post-rollout OpenObserve soak watch
// (openobserve-ro) and automatic rollback thresholds.
type SoakConfig struct {
	// Duration is the total post-rollout soak observation window. Default: 15m.
	Duration time.Duration `json:"duration,omitempty"`
	// PollInterval is how frequently openobserve-ro queries run during the soak.
	// Default: 30s.
	PollInterval time.Duration `json:"poll_interval,omitempty"`
	// ConsecutiveBreaches is how many consecutive unhealthy polls are required
	// before triggering rollback. Default: 1.
	ConsecutiveBreaches int `json:"consecutive_breaches,omitempty"`

	// Thresholds that trip a post-rollout regression.
	MaxErrorRatePct  float64 `json:"max_error_rate_pct,omitempty"`
	MaxErrorCount    int     `json:"max_error_count,omitempty"`
	MaxCrashLoopPods int     `json:"max_crash_loop_pods,omitempty"`
	MaxNotReadyPods  int     `json:"max_not_ready_pods,omitempty"`
	MaxActiveAlerts  int     `json:"max_active_alerts,omitempty"`

	// OpenObserve read-only queries (generic; configured per deployment).
	ErrorRateQuery        string `json:"error_rate_query,omitempty"`
	CrashLoopQuery        string `json:"crash_loop_query,omitempty"`
	ActiveAlertsQuery     string `json:"active_alerts_query,omitempty"`
	TraceCorrelationQuery string `json:"trace_correlation_query,omitempty"`

	// CorrelatedEvidenceLimit caps the number of error logs/traces attached to
	// a rollback PR and urgent escalation. Default: 25.
	CorrelatedEvidenceLimit int `json:"correlated_evidence_limit,omitempty"`

	// AutoRollback controls whether a regression automatically opens a clean
	// rollback PR restoring prior pinned digests. Nil defaults to true.
	AutoRollback *bool `json:"auto_rollback,omitempty"`
	// EscalateOnRegression controls whether a regression emits an urgent
	// operator escalation. Nil defaults to true.
	EscalateOnRegression *bool `json:"escalate_on_regression,omitempty"`
}

// Normalize validates cfg and returns a normalized copy with defaults filled.
func (cfg Config) Normalize() (Config, error) {
	out := cfg
	if out.WorkflowName == "" {
		out.WorkflowName = DefaultWorkflowName
	}
	if strings.TrimSpace(out.DeployEnv) == "" {
		return Config{}, errors.New("release-steward: deploy_env is required")
	}
	if !componentPattern.MatchString(out.DeployEnv) {
		return Config{}, fmt.Errorf("release-steward: deploy_env %q contains invalid characters", out.DeployEnv)
	}
	if strings.TrimSpace(out.TargetEnvironment) == "" {
		return Config{}, errors.New("release-steward: target_environment is required")
	}
	if !componentPattern.MatchString(out.TargetEnvironment) {
		return Config{}, fmt.Errorf("release-steward: target_environment %q contains invalid characters", out.TargetEnvironment)
	}
	if out.EventTrigger == "" {
		out.EventTrigger = DefaultEventTrigger
	}
	if !ValidRepoName(out.Fleet.Repository) {
		return Config{}, fmt.Errorf("release-steward: fleet.repository %q must be owner/repo", out.Fleet.Repository)
	}
	if out.Fleet.BaseBranch == "" {
		out.Fleet.BaseBranch = DefaultFleetBaseBranch
	}
	if !ValidBranchName(out.Fleet.BaseBranch) {
		return Config{}, fmt.Errorf("release-steward: invalid fleet.base_branch %q", out.Fleet.BaseBranch)
	}
	if out.Fleet.PromotionBranchPrefix == "" {
		out.Fleet.PromotionBranchPrefix = DefaultPromotionBranchPrefix
	}
	if !ValidBranchName(out.Fleet.PromotionBranchPrefix + "check") {
		return Config{}, fmt.Errorf("release-steward: invalid fleet.promotion_branch_prefix %q", out.Fleet.PromotionBranchPrefix)
	}
	if out.Fleet.RollbackBranchPrefix == "" {
		out.Fleet.RollbackBranchPrefix = DefaultRollbackBranchPrefix
	}
	if !ValidBranchName(out.Fleet.RollbackBranchPrefix + "check") {
		return Config{}, fmt.Errorf("release-steward: invalid fleet.rollback_branch_prefix %q", out.Fleet.RollbackBranchPrefix)
	}
	if err := validateMCPEndpoint("fleet.scm", &out.Fleet.SCM); err != nil {
		return Config{}, err
	}
	if out.Zot.BaseURL != "" {
		if err := validateHTTPURL("zot.base_url", out.Zot.BaseURL); err != nil {
			return Config{}, err
		}
	}
	if err := validateTokenFile("zot.token_file", out.Zot.TokenFile); err != nil {
		return Config{}, err
	}
	if err := validateMCPEndpoint("factory_state", &out.FactoryState); err != nil {
		return Config{}, err
	}
	if err := validateMCPEndpoint("openobserve", &out.OpenObserve); err != nil {
		return Config{}, err
	}
	if out.BatchWindow < 0 {
		return Config{}, errors.New("release-steward: batch_window must be non-negative")
	}
	if out.BatchWindow == 0 {
		out.BatchWindow = DefaultBatchWindow
	}
	if out.MaxBatchSize < 0 {
		return Config{}, errors.New("release-steward: max_batch_size must be non-negative")
	}
	if out.MaxBatchSize == 0 {
		out.MaxBatchSize = DefaultMaxBatchSize
	}
	if out.RequireSignedDigests == nil {
		t := true
		out.RequireSignedDigests = &t
	}
	if len(out.RequiredChecks) == 0 {
		out.RequiredChecks = slices.Clone(DefaultRequiredChecks)
	} else {
		out.RequiredChecks = slices.Clone(out.RequiredChecks)
	}
	if len(out.UrgentLabels) == 0 {
		out.UrgentLabels = slices.Clone(DefaultUrgentLabels)
	} else {
		out.UrgentLabels = slices.Clone(out.UrgentLabels)
	}
	if len(out.UrgentSources) == 0 {
		out.UrgentSources = slices.Clone(DefaultUrgentSources)
	} else {
		out.UrgentSources = slices.Clone(out.UrgentSources)
	}
	if out.CanaryAutoPromote.PolicyID == "" {
		out.CanaryAutoPromote.PolicyID = DefaultCanaryPolicyID
	}
	if out.CanaryAutoPromote.MaxBlastRadius < 0 {
		return Config{}, errors.New("release-steward: canary_auto_promote.max_blast_radius must be non-negative")
	}
	if out.CanaryAutoPromote.Cooldown < 0 {
		return Config{}, errors.New("release-steward: canary_auto_promote.cooldown must be non-negative")
	}
	if out.CanaryAutoPromote.AntiThrashWindow < 0 {
		return Config{}, errors.New("release-steward: canary_auto_promote.anti_thrash_window must be non-negative")
	}
	if out.CanaryAutoPromote.MaxAttemptsPerWindow < 0 {
		return Config{}, errors.New("release-steward: canary_auto_promote.max_attempts_per_window must be non-negative")
	}
	if out.CanaryAutoPromote.RequireDevVMChecks == nil {
		t := true
		out.CanaryAutoPromote.RequireDevVMChecks = &t
	}
	if out.CanaryAutoPromote.RequireSignedDigests == nil {
		t := true
		out.CanaryAutoPromote.RequireSignedDigests = &t
	}
	out.CanaryAutoPromote.AllowedComponents = slices.Clone(out.CanaryAutoPromote.AllowedComponents)
	out.CanaryAutoPromote.AllowedEnvironments = slices.Clone(out.CanaryAutoPromote.AllowedEnvironments)
	out.CanaryAutoPromote.ProtectedPaths = slices.Clone(out.CanaryAutoPromote.ProtectedPaths)

	seenComponents := make(map[string]bool, len(out.Artifacts))
	out.Artifacts = slices.Clone(out.Artifacts)
	for i, rule := range out.Artifacts {
		if !componentPattern.MatchString(rule.Component) {
			return Config{}, fmt.Errorf("release-steward: artifacts[%d].component %q is invalid", i, rule.Component)
		}
		if seenComponents[rule.Component] {
			return Config{}, fmt.Errorf("release-steward: duplicate artifact component %q", rule.Component)
		}
		seenComponents[rule.Component] = true
		if !ValidRepoName(rule.SourceRepo) {
			return Config{}, fmt.Errorf("release-steward: artifacts[%d].source_repo %q must be owner/repo", i, rule.SourceRepo)
		}
		if strings.TrimSpace(rule.Image) == "" || strings.ContainsAny(rule.Image, " \t\n@:") {
			return Config{}, fmt.Errorf("release-steward: artifacts[%d].image %q must be a repository name without tag or digest", i, rule.Image)
		}
		if !ValidRelativeManifestPath(rule.ManifestPath) {
			return Config{}, fmt.Errorf("release-steward: artifacts[%d].manifest_path %q must be a clean relative path", i, rule.ManifestPath)
		}
	}

	if err := normalizeSoak(&out.Soak); err != nil {
		return Config{}, err
	}
	return out, nil
}

func normalizeSoak(s *SoakConfig) error {
	if s.Duration < 0 {
		return errors.New("release-steward: soak.duration must be non-negative")
	}
	if s.Duration == 0 {
		s.Duration = DefaultSoakDuration
	}
	if s.PollInterval < 0 {
		return errors.New("release-steward: soak.poll_interval must be non-negative")
	}
	if s.PollInterval == 0 {
		s.PollInterval = DefaultSoakPollInterval
	}
	if s.PollInterval > s.Duration {
		s.PollInterval = s.Duration
	}
	if s.ConsecutiveBreaches < 0 {
		return errors.New("release-steward: soak.consecutive_breaches must be non-negative")
	}
	if s.ConsecutiveBreaches == 0 {
		s.ConsecutiveBreaches = DefaultConsecutiveBreaches
	}
	if math.IsNaN(s.MaxErrorRatePct) || math.IsInf(s.MaxErrorRatePct, 0) || s.MaxErrorRatePct < 0 || s.MaxErrorRatePct > 100 {
		return errors.New("release-steward: soak.max_error_rate_pct must be between 0 and 100")
	}
	if s.MaxErrorRatePct == 0 {
		s.MaxErrorRatePct = DefaultMaxErrorRatePct
	}
	if s.MaxErrorCount < 0 {
		return errors.New("release-steward: soak.max_error_count must be non-negative")
	}
	if s.MaxCrashLoopPods < 0 {
		return errors.New("release-steward: soak.max_crash_loop_pods must be non-negative")
	}
	if s.MaxCrashLoopPods == 0 {
		s.MaxCrashLoopPods = DefaultMaxCrashLoopPods
	}
	if s.MaxNotReadyPods < 0 {
		return errors.New("release-steward: soak.max_not_ready_pods must be non-negative")
	}
	if s.MaxNotReadyPods == 0 {
		s.MaxNotReadyPods = DefaultMaxNotReadyPods
	}
	if s.MaxActiveAlerts < 0 {
		return errors.New("release-steward: soak.max_active_alerts must be non-negative")
	}
	if s.MaxActiveAlerts == 0 {
		s.MaxActiveAlerts = DefaultMaxActiveAlerts
	}
	if s.CorrelatedEvidenceLimit < 0 {
		return errors.New("release-steward: soak.correlated_evidence_limit must be non-negative")
	}
	if s.CorrelatedEvidenceLimit == 0 {
		s.CorrelatedEvidenceLimit = DefaultCorrelatedEvidenceLimit
	}
	if s.AutoRollback == nil {
		t := true
		s.AutoRollback = &t
	}
	if s.EscalateOnRegression == nil {
		t := true
		s.EscalateOnRegression = &t
	}
	return nil
}

func validateMCPEndpoint(name string, ep *MCPEndpoint) error {
	if ep.URL != "" {
		if err := validateHTTPURL(name+".url", ep.URL); err != nil {
			return err
		}
	}
	if err := validateTokenFile(name+".token_file", ep.TokenFile); err != nil {
		return err
	}
	if ep.Timeout < 0 {
		return fmt.Errorf("release-steward: %s.timeout must be non-negative", name)
	}
	if ep.Timeout == 0 {
		ep.Timeout = 30 * time.Second
	}
	return nil
}

func validateHTTPURL(field, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return fmt.Errorf("release-steward: %s must be an absolute http/https URL without userinfo", field)
	}
	return nil
}

func validateTokenFile(field, p string) error {
	if p == "" {
		return nil
	}
	if !filepath.IsAbs(p) || strings.ContainsRune(p, 0) {
		return fmt.Errorf("release-steward: %s must be an absolute path", field)
	}
	return nil
}

// RequireSignatures reports whether cfg requires Forgejo/BuildKit signatures
// in zot for promoted image digests (default: true).
func (cfg Config) RequireSignatures() bool {
	if cfg.RequireSignedDigests == nil {
		return true
	}
	return *cfg.RequireSignedDigests
}

// AutoRollbackEnabled reports whether post-rollout regressions automatically
// open rollback PRs (default: true).
func (s SoakConfig) AutoRollbackEnabled() bool {
	if s.AutoRollback == nil {
		return true
	}
	return *s.AutoRollback
}

// EscalateOnRegressionEnabled reports whether post-rollout regressions emit an
// urgent operator escalation (default: true).
func (s SoakConfig) EscalateOnRegressionEnabled() bool {
	if s.EscalateOnRegression == nil {
		return true
	}
	return *s.EscalateOnRegression
}

// ValidRepoName checks owner/repo format without traversal or whitespace.
func ValidRepoName(repo string) bool {
	return repoPattern.MatchString(repo) && !strings.Contains(repo, "..")
}

// ValidDigest checks strict immutable sha256:<64 hex> digest syntax.
func ValidDigest(digest string) bool {
	return digestPattern.MatchString(digest)
}

// ValidBranchName checks Git branch safety.
func ValidBranchName(b string) bool {
	if b == "" || strings.HasPrefix(b, "-") || strings.HasPrefix(b, "/") || strings.HasSuffix(b, "/") ||
		strings.HasSuffix(b, ".") || strings.HasSuffix(b, ".lock") ||
		strings.Contains(b, "..") || strings.Contains(b, "//") || strings.Contains(b, "@{") || b == "@" {
		return false
	}
	for i := range len(b) {
		c := b[i]
		if c <= 0x20 || c >= 0x7f {
			return false
		}
		switch c {
		case '~', '^', ':', '?', '*', '[', '\\':
			return false
		}
	}
	return true
}

// ValidRelativeManifestPath ensures a fleet manifest path is clean, relative,
// and cannot escape the repository root.
func ValidRelativeManifestPath(p string) bool {
	if p == "" || strings.HasPrefix(p, "/") || strings.ContainsRune(p, 0) || strings.Contains(p, `\`) {
		return false
	}
	parts := strings.Split(p, "/")
	if slices.Contains(parts, "..") {
		return false
	}
	clean := path.Clean(p)
	return clean != "." && clean != ".." && !strings.HasPrefix(clean, "../")
}

// UnmarshalJSON accepts either Go duration strings (e.g. "15m", "30s") or
// integer nanoseconds for BatchWindow.
func (cfg *Config) UnmarshalJSON(data []byte) error {
	type alias Config
	aux := struct {
		*alias
		BatchWindow json.RawMessage `json:"batch_window,omitempty"`
	}{alias: (*alias)(cfg)}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&aux); err != nil {
		return err
	}
	if len(aux.BatchWindow) > 0 {
		d, err := parseJSONDuration(aux.BatchWindow)
		if err != nil {
			return fmt.Errorf("release-steward: batch_window: %w", err)
		}
		cfg.BatchWindow = d
	}
	return nil
}

// UnmarshalJSON accepts either Go duration strings or integer nanoseconds for
// Duration and PollInterval.
func (s *SoakConfig) UnmarshalJSON(data []byte) error {
	type alias SoakConfig
	aux := struct {
		*alias
		Duration     json.RawMessage `json:"duration,omitempty"`
		PollInterval json.RawMessage `json:"poll_interval,omitempty"`
	}{alias: (*alias)(s)}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&aux); err != nil {
		return err
	}
	if len(aux.Duration) > 0 {
		d, err := parseJSONDuration(aux.Duration)
		if err != nil {
			return fmt.Errorf("release-steward: soak.duration: %w", err)
		}
		s.Duration = d
	}
	if len(aux.PollInterval) > 0 {
		d, err := parseJSONDuration(aux.PollInterval)
		if err != nil {
			return fmt.Errorf("release-steward: soak.poll_interval: %w", err)
		}
		s.PollInterval = d
	}
	return nil
}

// UnmarshalJSON accepts either Go duration strings or integer nanoseconds for
// Timeout.
func (ep *MCPEndpoint) UnmarshalJSON(data []byte) error {
	type alias MCPEndpoint
	aux := struct {
		*alias
		Timeout json.RawMessage `json:"timeout,omitempty"`
	}{alias: (*alias)(ep)}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&aux); err != nil {
		return err
	}
	if len(aux.Timeout) > 0 {
		d, err := parseJSONDuration(aux.Timeout)
		if err != nil {
			return fmt.Errorf("release-steward: timeout: %w", err)
		}
		ep.Timeout = d
	}
	return nil
}

func parseJSONDuration(raw json.RawMessage) (time.Duration, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return 0, err
		}
		if strings.TrimSpace(s) == "" {
			return 0, nil
		}
		return time.ParseDuration(s)
	}
	var ns int64
	if err := json.Unmarshal(trimmed, &ns); err != nil {
		return 0, err
	}
	return time.Duration(ns), nil
}

// LoadConfig parses and validates a JSON deployment configuration for
// release-steward.
func LoadConfig(raw []byte) (Config, error) {
	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return Config{}, fmt.Errorf("release-steward: parse config: %w", err)
	}
	return cfg.Normalize()
}

// LoadConfigFile reads, parses, and validates a release-steward deployment
// config file from disk.
func LoadConfigFile(filePath string) (Config, error) {
	if !filepath.IsAbs(filePath) {
		return Config{}, fmt.Errorf("release-steward: config file %q must be an absolute path", filePath)
	}
	raw, err := os.ReadFile(filePath) // #nosec G304 -- operator-configured deployment config file
	if err != nil {
		return Config{}, fmt.Errorf("release-steward: read config file: %w", err)
	}
	return LoadConfig(raw)
}
