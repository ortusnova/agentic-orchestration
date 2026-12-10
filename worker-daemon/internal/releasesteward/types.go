package releasesteward

import (
	"errors"
	"fmt"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Hatchet workflow step names under the "release-steward" workflow namespace.
const (
	StepCollectAndVerify    = "collect_and_verify"
	StepStagePromotion      = "stage_promotion"
	StepHumanApprovalGate   = "human_approval_gate"
	StepSoakWatch           = "soak_watch"
	WorkflowActionNamespace = "release-steward"
)

// Sentinel errors distinguishing verification refusals, human waits, and
// rollback/soak failures.
var (
	// ErrVerificationRefused indicates that no candidate build passed zot
	// signed-digest and required dev/ENV=vm verification. Wraps
	// deliverable.ErrGateFailed so Hatchet does not blindly retry in place.
	ErrVerificationRefused = fmt.Errorf("%w: release-steward verification refused", deliverable.ErrGateFailed)
	// ErrNoRollbackPins indicates a regression occurred but prior pinned
	// digests were unavailable to construct a clean rollback PR.
	ErrNoRollbackPins = fmt.Errorf("%w: release-steward has no prior pinned digests for rollback", deliverable.ErrGateFailed)
	// ErrPromotionNotMerged indicates soak watch was invoked before the
	// human-approved promotion PR merged.
	ErrPromotionNotMerged = fmt.Errorf("%w: release-steward promotion PR is not merged yet", deliverable.ErrHumanWait)
)

// PromotionStatus represents the lifecycle state of a batched fleet promotion.
type PromotionStatus string

const (
	PromotionStatusStaging          PromotionStatus = "staging"
	PromotionStatusAwaitingApproval PromotionStatus = "awaiting_human_approval"
	PromotionStatusMergedSoaking    PromotionStatus = "merged_soaking"
	PromotionStatusPromoted         PromotionStatus = "promoted"
	PromotionStatusRolledBack       PromotionStatus = "rolled_back"
	PromotionStatusFailed           PromotionStatus = "failed"
)

// RefusalCode classifies why a merged build was excluded from prod promotion.
type RefusalCode string

const (
	RefusalInvalidDigest          RefusalCode = "invalid_digest"
	RefusalDigestNotFoundInZot    RefusalCode = "digest_not_found_in_zot"
	RefusalMissingDigestSignature RefusalCode = "missing_digest_signature"
	RefusalUntrustedSigner        RefusalCode = "untrusted_signer"
	RefusalRequiredCheckFailed    RefusalCode = "required_check_failed"
	RefusalRequiredCheckMissing   RefusalCode = "required_check_missing"
	RefusalUnmappedArtifact       RefusalCode = "unmapped_artifact"
	RefusalStrictBatchAbort       RefusalCode = "strict_batch_abort"
)

// MergedBuild represents one pr.merged event / merged main build queued for
// promotion into the target fleet environment.
type MergedBuild struct {
	BuildID        string          `json:"build_id"`
	DeployEnv      string          `json:"deploy_env"`
	TargetEnv      string          `json:"target_environment"`
	Repository     string          `json:"repository"`
	PRNumber       int             `json:"pr_number"`
	PRURL          string          `json:"pr_url,omitempty"`
	Title          string          `json:"title"`
	CommitSHA      string          `json:"commit_sha"`
	Author         string          `json:"author,omitempty"`
	MergedAt       time.Time       `json:"merged_at"`
	Urgent         bool            `json:"urgent,omitempty"`
	SourceWorkflow string          `json:"source_workflow,omitempty"`
	Labels         []string        `json:"labels,omitempty"`
	Artifacts      []BuildArtifact `json:"artifacts"`
	// Checks optionally carries check snapshots reported alongside the build
	// event; factory-state authoritative check results are merged/preferred.
	Checks []CheckResult `json:"checks,omitempty"`
}

// BuildArtifact describes one container image digest produced by a merged build.
type BuildArtifact struct {
	Component    string `json:"component"`
	Image        string `json:"image"`         // repository without tag/digest
	Digest       string `json:"digest"`        // sha256:<64 hex>
	RegistryHost string `json:"registry_host"` // optional override
	ManifestPath string `json:"manifest_path"` // optional override; resolved from ArtifactRule
}

// CheckResult captures one verification check (e.g. "dev", "ENV=vm") for a
// merged commit SHA.
type CheckResult struct {
	Name       string    `json:"name"`
	Status     string    `json:"status"` // "passed", "failed", "pending"
	Summary    string    `json:"summary,omitempty"`
	URL        string    `json:"url,omitempty"`
	CommitSHA  string    `json:"commit_sha,omitempty"`
	FinishedAt time.Time `json:"finished_at,omitempty"`
}

// DigestVerification is the zot registry verification verdict for an immutable
// image digest and its Forgejo/BuildKit signature.
type DigestVerification struct {
	Component      string            `json:"component,omitempty"`
	RegistryHost   string            `json:"registry_host,omitempty"`
	Image          string            `json:"image"`
	Digest         string            `json:"digest"`
	Exists         bool              `json:"exists"`
	Signed         bool              `json:"signed"`
	SignatureRef   string            `json:"signature_ref,omitempty"`
	SignerIdentity string            `json:"signer_identity,omitempty"`
	VerifiedAt     time.Time         `json:"verified_at"`
	Annotations    map[string]string `json:"annotations,omitempty"`
	Reason         string            `json:"reason,omitempty"`
}

// RefusedBuild records a candidate build that failed verification and was
// excluded from promotion.
type RefusedBuild struct {
	BuildID    string      `json:"build_id"`
	Repository string      `json:"repository"`
	PRNumber   int         `json:"pr_number"`
	CommitSHA  string      `json:"commit_sha"`
	Code       RefusalCode `json:"code"`
	Reason     string      `json:"reason"`
}

// DigestPin represents one exact immutable image digest pin in the fleet repo.
type DigestPin struct {
	Component      string `json:"component"`
	ManifestPath   string `json:"manifest_path"`
	Image          string `json:"image"`
	Digest         string `json:"digest"`
	PreviousDigest string `json:"previous_digest,omitempty"`
	SignatureRef   string `json:"signature_ref,omitempty"`
	SignerIdentity string `json:"signer_identity,omitempty"`
}

// CollectAndVerifyInput is the trigger payload for StepCollectAndVerify
// (typically delivered by a pr.merged event or periodic batch sweep).
type CollectAndVerifyInput struct {
	DeployEnv         string       `json:"deploy_env"`
	TargetEnvironment string       `json:"target_environment,omitempty"`
	Build             *MergedBuild `json:"build,omitempty"`
	Urgent            bool         `json:"urgent,omitempty"`
	ForceFlush        bool         `json:"force_flush,omitempty"`
}

// BatchVerificationOutput is the output of StepCollectAndVerify.
type BatchVerificationOutput struct {
	Status              string                   `json:"status"` // "ready", "waiting_batch_window", "empty"
	Ready               bool                     `json:"ready"`
	DeployEnv           string                   `json:"deploy_env"`
	TargetEnvironment   string                   `json:"target_environment"`
	UrgentFastPath      bool                     `json:"urgent_fast_path,omitempty"`
	BatchWaitBypassed   bool                     `json:"batch_wait_bypassed,omitempty"`
	BatchReason         string                   `json:"batch_reason,omitempty"`
	WaitRemaining       time.Duration            `json:"wait_remaining,omitempty"`
	PendingBuildIDs     []string                 `json:"pending_build_ids,omitempty"`
	IncludedBuilds      []MergedBuild            `json:"included_builds,omitempty"`
	RefusedBuilds       []RefusedBuild           `json:"refused_builds,omitempty"`
	VerifiedPins        []DigestPin              `json:"verified_pins,omitempty"`
	DigestVerifications []DigestVerification     `json:"digest_verifications,omitempty"`
	CheckResults        map[string][]CheckResult `json:"check_results,omitempty"` // keyed by build_id
}

// PullRequestInfo describes a fleet promotion or rollback pull request.
type PullRequestInfo struct {
	Number      int       `json:"number"`
	URL         string    `json:"url"`
	Branch      string    `json:"branch"`
	HeadSHA     string    `json:"head_sha,omitempty"`
	State       string    `json:"state,omitempty"` // "open", "merged", "closed"
	Merged      bool      `json:"merged"`
	MergedAt    time.Time `json:"merged_at,omitempty"`
	MergedBy    string    `json:"merged_by,omitempty"`
	MergeCommit string    `json:"merge_commit,omitempty"`
	Updated     bool      `json:"updated,omitempty"`
}

// PromotionRecord is persisted in factory-state to track a batched promotion
// across human approval wait, soak watch, and rollback.
type PromotionRecord struct {
	PromotionID         string                   `json:"promotion_id"`
	DeployEnv           string                   `json:"deploy_env"`
	TargetEnvironment   string                   `json:"target_environment"`
	FleetRepo           string                   `json:"fleet_repo"`
	Status              PromotionStatus          `json:"status"`
	Urgent              bool                     `json:"urgent,omitempty"`
	PR                  PullRequestInfo          `json:"pr"`
	RollbackPR          *PullRequestInfo         `json:"rollback_pr,omitempty"`
	Pins                []DigestPin              `json:"pins"`
	RollbackPins        []DigestPin              `json:"rollback_pins"`
	IncludedBuilds      []MergedBuild            `json:"included_builds"`
	RefusedBuilds       []RefusedBuild           `json:"refused_builds,omitempty"`
	DigestVerifications []DigestVerification     `json:"digest_verifications,omitempty"`
	CheckResults        map[string][]CheckResult `json:"check_results,omitempty"`
	ProofBundle         string                   `json:"proof_bundle"`
	PolicyDecision      PromotionPolicyDecision  `json:"policy_decision"`
	EscalationEmitted   bool                     `json:"escalation_emitted,omitempty"`
	CreatedAt           time.Time                `json:"created_at"`
	UpdatedAt           time.Time                `json:"updated_at"`
}

// StagePromotionOutput is the output of StepStagePromotion.
type StagePromotionOutput struct {
	Skipped           bool                    `json:"skipped,omitempty"`
	SkipReason        string                  `json:"skip_reason,omitempty"`
	PromotionID       string                  `json:"promotion_id,omitempty"`
	DeployEnv         string                  `json:"deploy_env"`
	TargetEnvironment string                  `json:"target_environment"`
	UpdatedExistingPR bool                    `json:"updated_existing_pr,omitempty"`
	UrgentFastPath    bool                    `json:"urgent_fast_path,omitempty"`
	PR                PullRequestInfo         `json:"pr"`
	Pins              []DigestPin             `json:"pins,omitempty"`
	RollbackPins      []DigestPin             `json:"rollback_pins,omitempty"`
	IncludedBuildIDs  []string                `json:"included_build_ids,omitempty"`
	ProofBundle       string                  `json:"proof_bundle,omitempty"`
	PolicyDecision    PromotionPolicyDecision `json:"policy_decision"`
}

// HumanGateInput is the input to StepHumanApprovalGate.
type HumanGateInput struct {
	DeployEnv   string `json:"deploy_env"`
	PromotionID string `json:"promotion_id,omitempty"`
	PRNumber    int    `json:"pr_number,omitempty"`
	Skipped     bool   `json:"skipped,omitempty"`
	SkipReason  string `json:"skip_reason,omitempty"`
}

// HumanGateOutput is the output of StepHumanApprovalGate. When NeedsHuman is
// true, hatchet.Worker automatically parks the step as ErrorKindHumanWait with
// ShouldNotRetry=true.
type HumanGateOutput struct {
	Skipped        bool                    `json:"skipped,omitempty"`
	SkipReason     string                  `json:"skip_reason,omitempty"`
	Approved       bool                    `json:"approved"`
	NeedsHuman     bool                    `json:"needs_human"`
	VerdictReason  string                  `json:"verdict_reason,omitempty"`
	PromotionID    string                  `json:"promotion_id"`
	PR             PullRequestInfo         `json:"pr"`
	RollbackPins   []DigestPin             `json:"rollback_pins,omitempty"`
	PolicyDecision PromotionPolicyDecision `json:"policy_decision"`
}

// SoakWatchInput is the input to StepSoakWatch after a promotion PR merges.
type SoakWatchInput struct {
	DeployEnv   string `json:"deploy_env"`
	PromotionID string `json:"promotion_id,omitempty"`
	PRNumber    int    `json:"pr_number,omitempty"`
	Skipped     bool   `json:"skipped,omitempty"`
	SkipReason  string `json:"skip_reason,omitempty"`
}

// TimeRange defines an OpenObserve query window.
type TimeRange struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

// ErrorRateSample is returned by openobserve-ro error-rate queries.
type ErrorRateSample struct {
	ErrorRatePct float64    `json:"error_rate_pct"`
	ErrorCount   int        `json:"error_count"`
	TotalCount   int        `json:"total_count"`
	TopErrors    []LogEntry `json:"top_errors,omitempty"`
	SampledAt    time.Time  `json:"sampled_at"`
}

// PodStatus captures one crashing or unready pod observed in openobserve-ro.
type PodStatus struct {
	Namespace    string `json:"namespace"`
	Pod          string `json:"pod"`
	Container    string `json:"container,omitempty"`
	Reason       string `json:"reason"`
	RestartCount int    `json:"restart_count"`
	Message      string `json:"message,omitempty"`
}

// PodHealthSample is returned by openobserve-ro pod crashloop/readiness queries.
type PodHealthSample struct {
	CrashLoopPods []PodStatus `json:"crash_loop_pods,omitempty"`
	NotReadyPods  []PodStatus `json:"not_ready_pods,omitempty"`
	SampledAt     time.Time   `json:"sampled_at"`
}

// ActiveAlert is a firing alert observed in openobserve-ro.
type ActiveAlert struct {
	Name     string            `json:"name"`
	Severity string            `json:"severity"`
	State    string            `json:"state"` // "firing", "resolved"
	Summary  string            `json:"summary"`
	StartsAt time.Time         `json:"starts_at"`
	Labels   map[string]string `json:"labels,omitempty"`
}

// LogEntry is one correlated error log line retrieved from openobserve-ro.
type LogEntry struct {
	Timestamp time.Time         `json:"timestamp"`
	Service   string            `json:"service,omitempty"`
	Level     string            `json:"level,omitempty"`
	Message   string            `json:"message"`
	TraceID   string            `json:"trace_id,omitempty"`
	SpanID    string            `json:"span_id,omitempty"`
	Fields    map[string]string `json:"fields,omitempty"`
}

// TraceSummary is one correlated error trace retrieved from openobserve-ro.
type TraceSummary struct {
	TraceID    string    `json:"trace_id"`
	Service    string    `json:"service"`
	Operation  string    `json:"operation"`
	Status     string    `json:"status"`
	DurationMs float64   `json:"duration_ms"`
	ErrorMsg   string    `json:"error_message,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
}

// ThresholdBreach records one tripped soak-watch health check.
type ThresholdBreach struct {
	Metric    string `json:"metric"` // "error_rate", "error_count", "pod_crashloop", "pod_not_ready", "active_alerts"
	Observed  string `json:"observed"`
	Threshold string `json:"threshold"`
	Summary   string `json:"summary"`
}

// SoakWatchOutput is the output of StepSoakWatch.
type SoakWatchOutput struct {
	Skipped            bool              `json:"skipped,omitempty"`
	SkipReason         string            `json:"skip_reason,omitempty"`
	PromotionID        string            `json:"promotion_id"`
	Status             PromotionStatus   `json:"status"` // "promoted" or "rolled_back"
	Healthy            bool              `json:"healthy"`
	RegressionDetected bool              `json:"regression_detected"`
	PollsCompleted     int               `json:"polls_completed"`
	SoakStartedAt      time.Time         `json:"soak_started_at"`
	SoakEndedAt        time.Time         `json:"soak_ended_at"`
	Breaches           []ThresholdBreach `json:"breaches,omitempty"`
	CrashLoopPods      []PodStatus       `json:"crash_loop_pods,omitempty"`
	NotReadyPods       []PodStatus       `json:"not_ready_pods,omitempty"`
	ActiveAlerts       []ActiveAlert     `json:"active_alerts,omitempty"`
	CorrelatedLogs     []LogEntry        `json:"correlated_logs,omitempty"`
	CorrelatedTraces   []TraceSummary    `json:"correlated_traces,omitempty"`
	RollbackPR         *PullRequestInfo  `json:"rollback_pr,omitempty"`
	RestoredPins       []DigestPin       `json:"restored_pins,omitempty"`
	EscalationEmitted  bool              `json:"escalation_emitted,omitempty"`
	Summary            string            `json:"summary"`
}

// Escalation represents an operator attention inbox notification emitted via
// factory-state MCP.
type Escalation struct {
	EscalationID      string            `json:"escalation_id"`
	DeployEnv         string            `json:"deploy_env"`
	TargetEnvironment string            `json:"target_environment"`
	Severity          string            `json:"severity"` // "urgent", "warning", "info"
	Category          string            `json:"category"` // "post_rollout_regression", "verification_refusal", "human_flux_approval"
	PromotionID       string            `json:"promotion_id,omitempty"`
	PRURL             string            `json:"pr_url,omitempty"`
	RollbackPRURL     string            `json:"rollback_pr_url,omitempty"`
	Title             string            `json:"title"`
	Summary           string            `json:"summary"`
	Breaches          []ThresholdBreach `json:"breaches,omitempty"`
	CorrelatedLogs    []LogEntry        `json:"correlated_logs,omitempty"`
	CorrelatedTraces  []TraceSummary    `json:"correlated_traces,omitempty"`
	RecommendedAction string            `json:"recommended_action,omitempty"`
	CreatedAt         time.Time         `json:"created_at"`
}

// PromotionPRRequest describes a batched promotion PR to open or update.
type PromotionPRRequest struct {
	FleetRepo   string      `json:"fleet_repo"`
	BaseBranch  string      `json:"base_branch"`
	Branch      string      `json:"branch"`
	ExistingPR  int         `json:"existing_pr,omitempty"`
	Title       string      `json:"title"`
	Body        string      `json:"body"`
	Labels      []string    `json:"labels,omitempty"`
	Pins        []DigestPin `json:"pins"`
	Urgent      bool        `json:"urgent,omitempty"`
	ProofBundle string      `json:"proof_bundle"`
}

// RollbackPRRequest describes a clean rollback PR restoring prior pinned digests.
type RollbackPRRequest struct {
	FleetRepo         string      `json:"fleet_repo"`
	BaseBranch        string      `json:"base_branch"`
	Branch            string      `json:"branch"`
	Title             string      `json:"title"`
	Body              string      `json:"body"`
	Labels            []string    `json:"labels,omitempty"`
	RestorePins       []DigestPin `json:"restore_pins"`
	FailedPromotionID string      `json:"failed_promotion_id"`
	FailedPRNumber    int         `json:"failed_pr_number"`
}

// Ensure errEmptyResponse is defined cleanly for client decoding.
var errEmptyResponse = errors.New("release-steward: empty response body")
