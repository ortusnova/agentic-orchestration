// Package cirehearsal implements outbound GitHub App PR polling, fail-closed
// changed-file classification, authenticated internal CI rehearsal triggering
// (POST /api/v1/ci/rehearse), and GitHub Check Run lifecycle reporting for
// Hatchet warm-vm CI rehearsals (ready to mount in ao-control --role=control).
package cirehearsal

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

const (
	// CheckRunName is the exact GitHub Check Run name preserved for branch
	// rulesets and engineering gate evaluation.
	CheckRunName = "warm-vm"

	// WorkflowName is the Hatchet workflow dispatched for runtime PR rehearsals.
	WorkflowName = "ci-rehearsal"

	// RefreshWorkflowName is the first-class Hatchet workflow dispatched to
	// warm a nested worker's ci-base baseline when target_os_layer_hash advances.
	RefreshWorkflowName = "warm-baseline-refresh"

	// PathRehearse is the authenticated internal HTTP endpoint for triggering
	// a PR rehearsal on demand (zero public inbound webhook exposure).
	PathRehearse = "/api/v1/ci/rehearse"

	// DefaultPackName is the default smolvm machine pack required for warm-vm CI.
	DefaultPackName = "homelab.smolmachine"

	// DefaultBaselineName is the default fast-vm-sandboxes warm baseline required
	// for warm-vm CI.
	DefaultBaselineName = "ci-base"

	// Baseline lifecycle state values advertised by worker-daemon via
	// baseline_<slug>_state.
	BaselineStateFresh   = "fresh"
	BaselineStateWarming = "warming"
	BaselineStateMissing = "missing"

	// Refresh modes dispatched to warm-baseline-refresh.
	RefreshModeBuild = "build"
	RefreshModePull  = "pull"

	// DefaultMaxRefreshFailures is the per-target_os_layer_hash consecutive
	// refresh failure ceiling before the circuit breaker trips fail-closed.
	DefaultMaxRefreshFailures = 2

	// SkippedOutsideBoundaryTitle is the exact Check Run title emitted when a
	// PR touches zero configured BoundaryPaths for its repository.
	SkippedOutsideBoundaryTitle = "warm-vm skipped (covered by Portable E2E (kind))"

	// WarmingBaselineMarkerPrefix marks a queued Check Run held while workers
	// warm ci-base to a new target_os_layer_hash so ao-control reuses it once
	// a fresh worker comes online without creating duplicate Check Runs.
	WarmingBaselineMarkerPrefix = "<!-- warming-baseline:"

	// DefaultBackendName is the sandbox backend required for nested warm-vm CI.
	DefaultBackendName = "smolvm"

	// DefaultPollInterval is the default outbound GitHub PR polling cadence.
	DefaultPollInterval = 20 * time.Second

	// DefaultRehearsalTimeout is the fail-closed upper bound waiting for a
	// dispatched Hatchet ci-rehearsal run to complete.
	DefaultRehearsalTimeout = 75 * time.Minute

	// DefaultProgressUpdateInterval throttles intermediate GitHub Check Run
	// progress updates while a Hatchet rehearsal is running.
	DefaultProgressUpdateInterval = 15 * time.Second

	// ApprovalLabel is the human CODEOWNER label that unlocks a one-time
	// automatic re-dispatch for performance/budget ratchet PRs.
	ApprovalLabel = "ratchet-approved"

	// ArchApprovalLabel is the human CODEOWNER label that unlocks a one-time
	// automatic re-dispatch for architecture/governance PRs.
	ArchApprovalLabel = "arch-approved"

	// ApprovalLabelMarker is embedded in Check Run markdown text whenever a
	// rehearsal was dispatched with ApprovalLabel present so the poller
	// auto-redispatches at most once per (repo, pr, head_sha) across HA restarts.
	ApprovalLabelMarker = "<!-- approval-label:ratchet-approved -->"

	// ArchApprovalLabelMarker is embedded in Check Run markdown text whenever a
	// rehearsal was dispatched with ArchApprovalLabel present.
	ArchApprovalLabelMarker = "<!-- approval-label:arch-approved -->"

	// DefaultTokenRefreshLeeway proactively refreshes cached GitHub App
	// installation tokens ahead of expiry.
	DefaultTokenRefreshLeeway = 5 * time.Minute

	// Check Run statuses defined by the GitHub Checks API.
	CheckStatusQueued     = "queued"
	CheckStatusInProgress = "in_progress"
	CheckStatusCompleted  = "completed"

	// Check Run conclusions emitted by this package.
	ConclusionSuccess = "success"
	ConclusionFailure = "failure"

	// Scalar Hatchet DesiredWorkerLabels comparator names matching Hatchet v1 gRPC.
	ComparatorEqual              = "EQUAL"
	ComparatorNotEqual           = "NOT_EQUAL"
	ComparatorGreaterThanOrEqual = "GREATER_THAN_OR_EQUAL"

	// Soft Hatchet scheduling preference thresholds and weights matching
	// worker-daemon/internal/deliverable/cirehearsal.StepRequirements so larger
	// nested workers score higher when free while smaller nested workers still
	// accept overflow.
	PreferredMinCPU       int32 = 16
	PreferredMinCPUWeight int32 = 100
	PreferredMinMemGiB    int32 = 32
	PreferredMinMemWeight int32 = 50
)

var (
	// ErrInvalidConfig indicates missing or malformed service/client configuration.
	ErrInvalidConfig = errors.New("cirehearsal: invalid configuration")
	// ErrInvalidRequest indicates a malformed or policy-invalid rehearsal request.
	ErrInvalidRequest = errors.New("cirehearsal: invalid request")
	// ErrRepoNotConfigured indicates a trigger targeted a repository not in the configured allowlist.
	ErrRepoNotConfigured = errors.New("cirehearsal: repository is not configured")
)

var (
	ownerNameRe = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$`)
	repoPartRe  = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}$`)
	commitSHARe = regexp.MustCompile(`^[0-9a-fA-F]{7,64}$`)
	tokenTextRe = regexp.MustCompile(`^[\x21-\x7e]+$`)
)

// PullRequest describes an open GitHub pull request discovered via outbound polling.
type PullRequest struct {
	Number  int      `json:"number"`
	Title   string   `json:"title,omitempty"`
	HeadSHA string   `json:"head_sha"`
	HeadRef string   `json:"head_ref,omitempty"`
	BaseRef string   `json:"base_ref,omitempty"`
	HTMLURL string   `json:"html_url,omitempty"`
	Draft   bool     `json:"draft,omitempty"`
	State   string   `json:"state,omitempty"`
	Labels  []string `json:"labels,omitempty"`
}

// HasLabel reports whether the pull request carries the given label name
// (case-insensitive).
func (p PullRequest) HasLabel(name string) bool {
	want := strings.TrimSpace(name)
	if want == "" {
		return false
	}
	for _, lbl := range p.Labels {
		if strings.EqualFold(strings.TrimSpace(lbl), want) {
			return true
		}
	}
	return false
}

// ChangedFile is one file reported by GitHub's PR files endpoint.
type ChangedFile struct {
	Filename         string `json:"filename"`
	Status           string `json:"status,omitempty"`
	PreviousFilename string `json:"previous_filename,omitempty"`
}

// Classification is the fail-closed result of ClassifyChangedFiles.
type Classification struct {
	NeedsRehearsal bool     `json:"needs_rehearsal"`
	Reason         string   `json:"reason"`
	Summary        string   `json:"summary"`
	RuntimeFiles   []string `json:"runtime_files,omitempty"`
	DocsOnlyFiles  []string `json:"docs_only_files,omitempty"`
}

// CheckRunOutput carries the markdown title, summary, and detailed text for a
// GitHub Check Run.
type CheckRunOutput struct {
	Title   string `json:"title"`
	Summary string `json:"summary"`
	Text    string `json:"text,omitempty"`
}

// CheckRunRequest creates or updates a GitHub Check Run.
type CheckRunRequest struct {
	Name        string          `json:"name,omitempty"`
	HeadSHA     string          `json:"head_sha,omitempty"`
	Status      string          `json:"status,omitempty"`
	Conclusion  string          `json:"conclusion,omitempty"`
	DetailsURL  string          `json:"details_url,omitempty"`
	ExternalID  string          `json:"external_id,omitempty"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
	Output      *CheckRunOutput `json:"output,omitempty"`
}

// CheckRun is the GitHub Check Run record returned by create/update operations.
type CheckRun struct {
	ID         int64           `json:"id"`
	Name       string          `json:"name"`
	HeadSHA    string          `json:"head_sha"`
	Status     string          `json:"status"`
	Conclusion string          `json:"conclusion,omitempty"`
	HTMLURL    string          `json:"html_url,omitempty"`
	DetailsURL string          `json:"details_url,omitempty"`
	ExternalID string          `json:"external_id,omitempty"`
	Output     *CheckRunOutput `json:"output,omitempty"`
}

// DesiredLabel mirrors Hatchet v1 gRPC DesiredWorkerLabels using scalar string
// or int32 values so control-plane dispatchers and tests inspect exact routing
// predicates without pulling in protobuf/gRPC dependencies.
type DesiredLabel struct {
	StrValue   *string `json:"str_value,omitempty"`
	IntValue   *int32  `json:"int_value,omitempty"`
	Required   bool    `json:"required"`
	Comparator string  `json:"comparator"`
	Weight     int32   `json:"weight,omitempty"`
}

// DispatchRequest is the structured payload dispatched to Hatchet's
// ci-rehearsal workflow.
type DispatchRequest struct {
	Repository          string                  `json:"repository"`
	PRNumber            int                     `json:"pr_number"`
	HeadSHA             string                  `json:"head_sha"`
	BaseRef             string                  `json:"base_ref,omitempty"`
	HeadRef             string                  `json:"head_ref,omitempty"`
	CheckRunID          int64                   `json:"check_run_id"`
	DeployEnv           string                  `json:"deploy_env"`
	Pack                string                  `json:"pack"`
	Baseline            string                  `json:"baseline"`
	BaselineCompatHash  string                  `json:"baseline_compat_hash,omitempty"`
	TargetOSLayerHash   string                  `json:"target_os_layer_hash,omitempty"`
	ChangedFiles        []string                `json:"changed_files,omitempty"`
	WorkstreamID        string                  `json:"workstream_id,omitempty"`
	DesiredWorkerLabels map[string]DesiredLabel `json:"desired_worker_labels"`
	RequestedBy         string                  `json:"requested_by,omitempty"`
	Timeout             time.Duration           `json:"timeout,omitempty"`
}

// DispatchReceipt acknowledges a queued Hatchet ci-rehearsal workflow run.
type DispatchReceipt struct {
	WorkflowRunID string `json:"workflow_run_id"`
	RunURL        string `json:"run_url,omitempty"`
	Accepted      bool   `json:"accepted"`
}

// RehearsalProgress carries an intermediate snapshot of a running Hatchet
// ci-rehearsal workflow used to update the GitHub Check Run while in_progress.
type RehearsalProgress struct {
	Status         string        `json:"status,omitempty"`
	WorkerID       string        `json:"worker_id,omitempty"`
	TaskExternalID string        `json:"task_external_id,omitempty"`
	Elapsed        time.Duration `json:"elapsed,omitempty"`
	LogTail        string        `json:"log_tail,omitempty"`
	RunURL         string        `json:"run_url,omitempty"`
}

// RehearsalOutcome is the terminal result reported for a dispatched rehearsal.
type RehearsalOutcome struct {
	Conclusion   string        `json:"conclusion"`
	Summary      string        `json:"summary"`
	DetailsText  string        `json:"details_text,omitempty"`
	RunURL       string        `json:"run_url,omitempty"`
	Duration     time.Duration `json:"duration,omitempty"`
	WorkerID     string        `json:"worker_id,omitempty"`
	BaselineHash string        `json:"baseline_hash,omitempty"`
	Error        string        `json:"error,omitempty"`
}

// NormalizeLabelSlug normalizes a pack or warm baseline name into a lowercase
// ASCII snake_case slug matching worker-daemon/internal/hatchet.NormalizeLabelSlug.
func NormalizeLabelSlug(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	lastSep := true
	for i := range len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteByte(c)
			lastSep = false
			continue
		}
		if !lastSep {
			b.WriteByte('_')
			lastSep = true
		}
	}
	return strings.Trim(b.String(), "_")
}

// PackLabelKey returns the scalar Hatchet worker label key for an installed
// smolvm pack (e.g., "homelab.smolmachine" -> "pack_homelab_smolmachine").
func PackLabelKey(pack string) string {
	slug := NormalizeLabelSlug(pack)
	if slug == "" {
		return ""
	}
	return "pack_" + slug
}

// WorkerInfo is a Hatchet worker record returned by
// GET /api/v1/tenants/{tenant}/worker.
type WorkerInfo struct {
	ID        string            `json:"id"`
	Name      string            `json:"name"`
	Status    string            `json:"status"`
	Labels    map[string]string `json:"labels,omitempty"`
	IntLabels map[string]int64  `json:"int_labels,omitempty"`
}

// IsOnline reports whether the worker is actively connected to Hatchet.
func (w WorkerInfo) IsOnline() bool {
	return strings.EqualFold(strings.TrimSpace(w.Status), "ACTIVE")
}

// WorkerID returns the worker's advertised worker_id label, falling back to
// its Hatchet name or ID.
func (w WorkerInfo) WorkerID() string {
	return firstNonEmpty(w.Labels["worker_id"], w.Name, w.ID)
}

// IsNestedSmolvm reports whether w is an online nested smolvm worker for deployEnv.
func (w WorkerInfo) IsNestedSmolvm(deployEnv string) bool {
	if !w.IsOnline() {
		return false
	}
	if strings.TrimSpace(w.Labels["deploy_env"]) != strings.TrimSpace(deployEnv) {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(w.Labels["nested"]), "true") {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(w.Labels["backend"]), DefaultBackendName)
}

// BaselineRefreshRequest is the payload dispatched to Hatchet's
// warm-baseline-refresh workflow.
type BaselineRefreshRequest struct {
	DeployEnv         string `json:"deploy_env"`
	WorkerID          string `json:"worker_id"`
	TargetOSLayerHash string `json:"target_os_layer_hash"`
	Baseline          string `json:"baseline"`
	Mode              string `json:"mode,omitempty"`
	Force             bool   `json:"force,omitempty"`
}

// BaselineLabelKey returns the scalar Hatchet worker label key for a warm
// baseline (e.g., "ci-base" -> "baseline_ci_base").
func BaselineLabelKey(baseline string) string {
	slug := NormalizeLabelSlug(baseline)
	if slug == "" {
		return ""
	}
	return "baseline_" + slug
}

// BaselineOSLabelKey returns the Hatchet label key carrying a baseline's
// 16-hex os_layer_hash (e.g., "ci-base" -> "baseline_ci_base_os").
func BaselineOSLabelKey(baseline string) string {
	base := BaselineLabelKey(baseline)
	if base == "" {
		return ""
	}
	return base + "_os"
}

// BaselineCompatLabelKey returns the Hatchet label key carrying a worker's
// storage_compat_hash cohort (e.g., "ci-base" -> "baseline_ci_base_compat").
func BaselineCompatLabelKey(baseline string) string {
	base := BaselineLabelKey(baseline)
	if base == "" {
		return ""
	}
	return base + "_compat"
}

// BaselineStateLabelKey returns the Hatchet label key carrying a baseline's
// live lifecycle state ("fresh"|"warming"|"missing").
func BaselineStateLabelKey(baseline string) string {
	base := BaselineLabelKey(baseline)
	if base == "" {
		return ""
	}
	return base + "_state"
}

// BuildDesiredWorkerLabels builds the exact scalar Hatchet DesiredWorkerLabels
// required to route a warm-vm ci-rehearsal step onto a capable nested worker.
func BuildDesiredWorkerLabels(deployEnv, pack, baseline, compatHash string) (map[string]DesiredLabel, error) {
	env := strings.TrimSpace(deployEnv)
	if env == "" {
		return nil, fmt.Errorf("%w: deploy_env is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(pack) == "" {
		pack = DefaultPackName
	}
	packKey := PackLabelKey(pack)
	if packKey == "" {
		return nil, fmt.Errorf("%w: invalid pack name %q", ErrInvalidConfig, pack)
	}
	if strings.TrimSpace(baseline) == "" {
		baseline = DefaultBaselineName
	}
	baselineKey := BaselineLabelKey(baseline)
	if baselineKey == "" {
		return nil, fmt.Errorf("%w: invalid baseline name %q", ErrInvalidConfig, baseline)
	}

	reqStr := func(val, comp string) DesiredLabel {
		v := val
		return DesiredLabel{
			StrValue:   &v,
			Required:   true,
			Comparator: comp,
		}
	}
	prefInt := func(val, weight int32) DesiredLabel {
		v := val
		return DesiredLabel{
			IntValue:   &v,
			Required:   false,
			Comparator: ComparatorGreaterThanOrEqual,
			Weight:     weight,
		}
	}

	out := map[string]DesiredLabel{
		"deploy_env":         reqStr(env, ComparatorEqual),
		"nested":             reqStr("true", ComparatorEqual),
		"backend":            reqStr(DefaultBackendName, ComparatorEqual),
		packKey:              reqStr("true", ComparatorEqual),
		"pressure_gate_open": reqStr("true", ComparatorEqual),
		"cpu":                prefInt(PreferredMinCPU, PreferredMinCPUWeight),
		"mem_gib":            prefInt(PreferredMinMemGiB, PreferredMinMemWeight),
	}
	if hash := strings.TrimSpace(compatHash); hash != "" {
		out[baselineKey] = reqStr(hash, ComparatorEqual)
	} else {
		out[baselineKey] = reqStr("", ComparatorNotEqual)
	}
	if stateKey := BaselineStateLabelKey(baseline); stateKey != "" {
		out[stateKey] = reqStr(BaselineStateFresh, ComparatorEqual)
	}
	return out, nil
}

// SplitGitHubRepo validates and canonicalizes an "owner/repo" GitHub repository
// identifier fail-closed.
func SplitGitHubRepo(full string) (owner, repo string, err error) {
	o, r, ok := strings.Cut(strings.TrimSpace(full), "/")
	if !ok || o == "" || r == "" || strings.Contains(r, "/") {
		return "", "", fmt.Errorf("%w: invalid repository %q (want owner/repo)", ErrInvalidRequest, full)
	}
	if !ownerNameRe.MatchString(o) {
		return "", "", fmt.Errorf("%w: invalid repository owner %q in %q", ErrInvalidRequest, o, full)
	}
	if !repoPartRe.MatchString(r) || r == "." || r == ".." || strings.HasPrefix(r, "-") || strings.HasSuffix(strings.ToLower(r), ".git") {
		return "", "", fmt.Errorf("%w: invalid repository name %q in %q", ErrInvalidRequest, r, full)
	}
	return strings.ToLower(o), strings.ToLower(r), nil
}

// ValidateCommitSHA validates and normalizes a Git commit SHA fail-closed.
func ValidateCommitSHA(sha string) (string, error) {
	trimmed := strings.TrimSpace(sha)
	if !commitSHARe.MatchString(trimmed) {
		return "", fmt.Errorf("%w: invalid head_sha %q", ErrInvalidRequest, sha)
	}
	return strings.ToLower(trimmed), nil
}
