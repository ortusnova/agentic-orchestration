// Package dispatcher implements the control-plane RBAC-approved,
// pkg/workclass-gated story dispatcher that mints scoped per-attempt tokens
// and triggers Hatchet's engineering Deliverable Adapter workflow.
//
// It is designed as a standalone internal package mounted into
// ao-control --role=control, decoupled from SQL via StoryLedger and from
// worker-daemon via exact wire-compatible StorySpec, ApprovalAttestation,
// and StepRequirements payloads.
package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// Default workflow and flow identifiers for dispatched engineering stories.
const (
	DefaultWorkflowName = "engineering"
	DefaultTokenFlow    = "engineering"
	DefaultBaseBranch   = "main"
	DefaultMergeStrat   = "squash"
	DefaultPollInterval = 15 * time.Second
	DefaultTenantID     = "default"

	// DefaultAdvisoryLockKey is the default PostgreSQL advisory lock key used
	// to serialize HA story-dispatcher ticks across control-plane replicas.
	DefaultAdvisoryLockKey int64 = 0x616f646973706174 // "aodispat"

	// NumericLabelScale matches worker-daemon's fixed-point x100 encoding for
	// fractional Hatchet DesiredWorkerLabels (e.g. gpu_vram_gib).
	NumericLabelScale = 100

	// Comparator constants matching Hatchet v1 WorkerLabelComparator enum names.
	ComparatorEqual              = "EQUAL"
	ComparatorNotEqual           = "NOT_EQUAL"
	ComparatorGreaterThanOrEqual = "GREATER_THAN_OR_EQUAL"
	ComparatorLessThanOrEqual    = "LESS_THAN_OR_EQUAL"
)

type tenantContextKey struct{}

// ContextWithTenantID attaches a verified tenant identifier to ctx for
// downstream ledger, metrics, and callback implementations.
func ContextWithTenantID(ctx context.Context, tenantID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, tenantContextKey{}, strings.TrimSpace(tenantID))
}

// TenantIDFromContext retrieves the verified tenant identifier attached to ctx.
func TenantIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if tid, ok := ctx.Value(tenantContextKey{}).(string); ok {
		return strings.TrimSpace(tid)
	}
	return ""
}

var (
	// ErrInvalidStory indicates a malformed story record or dispatch input.
	ErrInvalidStory = errors.New("dispatcher: invalid story")
	// ErrNotAuthorized indicates missing, invalid, or revoked RBAC approval.
	ErrNotAuthorized = errors.New("dispatcher: story not authorized")
	// ErrPolicyDenied indicates a canonical pkg/workclass policy refusal.
	ErrPolicyDenied = errors.New("dispatcher: workclass policy denied")
	// ErrConcurrencyLimited indicates a WorkClass or global concurrency/open-PR limit was reached.
	ErrConcurrencyLimited = errors.New("dispatcher: concurrency limit reached")
	// ErrDependenciesUnmet indicates the story still has unsatisfied dependencies.
	ErrDependenciesUnmet = errors.New("dispatcher: story dependencies unmet")
	// ErrAlreadyInFlight indicates the story is already being dispatched or running.
	ErrAlreadyInFlight = errors.New("dispatcher: story already in flight")
	// ErrStoryNotFound indicates a requested story ID does not exist in the ledger.
	ErrStoryNotFound = errors.New("dispatcher: story not found")
	// ErrTriggerFailed indicates the Hatchet workflow trigger call failed.
	ErrTriggerFailed = errors.New("dispatcher: hatchet trigger failed")
)

var storyIDPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9._-]{0,127}$`)

// ApprovalAttestation carries the authenticated control-plane RBAC approval
// verdict inside a Hatchet engineering step payload. Its JSON wire format
// matches worker-daemon/internal/deliverable/engineering.ApprovalAttestation
// field for field.
type ApprovalAttestation struct {
	ApprovedBy string   `json:"approved_by,omitempty"`
	Roles      []string `json:"roles,omitempty"`
	AuthMethod string   `json:"auth_method,omitempty"`
	AuditID    string   `json:"audit_id,omitempty"`
	Status     string   `json:"status"` // "approved", "draft", "rejected", "withdrawn", "canceled"
}

// Clone returns a deep copy of a, or nil when a is nil.
func (a *ApprovalAttestation) Clone() *ApprovalAttestation {
	if a == nil {
		return nil
	}
	cp := *a
	cp.Roles = slices.Clone(a.Roles)
	return &cp
}

// HasRole reports whether the attestation records role (case-insensitive).
func (a ApprovalAttestation) HasRole(role string) bool {
	for _, r := range a.Roles {
		if strings.EqualFold(strings.TrimSpace(r), role) {
			return true
		}
	}
	return false
}

// IsRevoked reports whether the attestation explicitly revokes or rejects execution.
func (a ApprovalAttestation) IsRevoked() bool {
	switch strings.ToLower(strings.TrimSpace(a.Status)) {
	case "rejected", "withdrawn", "canceled":
		return true
	case "cancel" + "led":
		return true
	default:
		return false
	}
}

// ValidateApproved verifies fail-closed that the attestation records an
// authenticated RBAC approver decision backed by an approval_audit record.
func (a ApprovalAttestation) ValidateApproved(storyID string) error {
	status := strings.ToLower(strings.TrimSpace(a.Status))
	if status != "approved" {
		return fmt.Errorf("%w: story %s approval status is %q (authenticated RBAC approval required)", ErrNotAuthorized, storyID, a.Status)
	}
	if strings.TrimSpace(a.ApprovedBy) == "" {
		return fmt.Errorf("%w: story %s approval lacks authenticated approved_by principal", ErrNotAuthorized, storyID)
	}
	if !a.HasRole("approver") {
		return fmt.Errorf("%w: story %s approval principal %q lacks required RBAC approver role", ErrNotAuthorized, storyID, a.ApprovedBy)
	}
	if strings.TrimSpace(a.AuthMethod) == "" {
		return fmt.Errorf("%w: story %s approval lacks auth_method", ErrNotAuthorized, storyID)
	}
	if strings.TrimSpace(a.AuditID) == "" {
		return fmt.Errorf("%w: story %s approval lacks approval_audit audit_id", ErrNotAuthorized, storyID)
	}
	return nil
}

// IsApproved reports whether the attestation passes fail-closed RBAC approval checks.
func (a ApprovalAttestation) IsApproved() bool {
	return a.ValidateApproved("") == nil
}

// RunRepository declares one repository checkout in a multi-repo sandbox,
// wire-compatible with worker-daemon/internal/protocol.RunRepository.
type RunRepository struct {
	Repo        string            `json:"repo"`
	Ref         string            `json:"ref,omitempty"`
	Access      string            `json:"access"`
	Mount       string            `json:"mount,omitempty"`
	Env         string            `json:"env,omitempty"`
	EnvBindings map[string]string `json:"env_bindings,omitempty"`
	SeedPath    string            `json:"seed_path,omitempty"`
	Primary     bool              `json:"primary,omitempty"`
}

// Clone returns a deep copy of r.
func (r RunRepository) Clone() RunRepository {
	out := r
	if len(r.EnvBindings) > 0 {
		out.EnvBindings = maps.Clone(r.EnvBindings)
	}
	return out
}

// StorySpec is the exact JSON wire payload expected by
// worker-daemon/internal/deliverable/engineering.Adapter.
type StorySpec struct {
	TenantID           string               `json:"tenant_id,omitempty"`
	StoryID            string               `json:"story_id"`
	Repository         string               `json:"repository"`
	BaseBranch         string               `json:"base_branch"`
	Branch             string               `json:"branch"`
	Title              string               `json:"title"`
	AcceptanceCriteria string               `json:"acceptance_criteria,omitempty"`
	ReviewMode         string               `json:"review_mode,omitempty"`
	RequireCI          bool                 `json:"require_ci,omitempty"`
	AutoMerge          bool                 `json:"auto_merge,omitempty"`
	MergeStrategy      string               `json:"merge_strategy,omitempty"`
	ResumeSnapshotRef  string               `json:"resume_snapshot_ref,omitempty"`
	ResumeFromWorkerID string               `json:"resume_from_worker_id,omitempty"`
	RemoteDir          string               `json:"remote_dir,omitempty"`
	WorkClass          *workclass.WorkClass `json:"work_class,omitempty"`
	WorkClassID        string               `json:"work_class_id,omitempty"`
	Approval           *ApprovalAttestation `json:"approval,omitempty"`
	HumanApproved      bool                 `json:"human_approved,omitempty"`
	Repositories       []RunRepository      `json:"repositories,omitempty"`
}

// StepRequirements declares the Hatchet scheduling predicates and resource
// bounds carried in the engineering workflow payload, wire-compatible with
// worker-daemon/internal/hatchet.StepRequirements.
type StepRequirements struct {
	DeployEnv         string            `json:"deploy_env"`
	WorkstreamID      string            `json:"workstream_id,omitempty"`
	Nested            bool              `json:"nested,omitempty"`
	GPU               string            `json:"gpu,omitempty"`
	GPUVRAMGiB        float64           `json:"gpu_vram_gib,omitempty"`
	GPUArch           string            `json:"gpu_arch,omitempty"`
	OS                string            `json:"os,omitempty"`
	Arch              string            `json:"arch,omitempty"`
	Backend           string            `json:"backend,omitempty"`
	RequiredPacks     []string          `json:"required_packs,omitempty"`
	RequiredBaselines []string          `json:"required_baselines,omitempty"`
	RequiredLabels    map[string]string `json:"required_labels,omitempty"`
	MinCPU            int               `json:"min_cpu,omitempty"`
	MaxCPU            int               `json:"max_cpu,omitempty"`
	MinMemGiB         int               `json:"min_mem_gib,omitempty"`
	MaxMemGiB         int               `json:"max_mem_gib,omitempty"`
	MinDiskGiB        int               `json:"min_disk_gib,omitempty"`
	MaxDiskGiB        int               `json:"max_disk_gib,omitempty"`
	PreferredWorkerID string            `json:"preferred_worker_id,omitempty"`
	StickyRequired    bool              `json:"sticky_required,omitempty"`
	Repositories      []RunRepository   `json:"repositories,omitempty"`
}

// Clone returns a deep copy of r.
func (r StepRequirements) Clone() StepRequirements {
	out := r
	out.RequiredPacks = slices.Clone(r.RequiredPacks)
	out.RequiredBaselines = slices.Clone(r.RequiredBaselines)
	if len(r.RequiredLabels) > 0 {
		out.RequiredLabels = maps.Clone(r.RequiredLabels)
	}
	if len(r.Repositories) > 0 {
		out.Repositories = make([]RunRepository, len(r.Repositories))
		for i, repo := range r.Repositories {
			out.Repositories[i] = repo.Clone()
		}
	}
	return out
}

// Validate checks that r is well-formed fail-closed.
func (r StepRequirements) Validate() error {
	if strings.TrimSpace(r.DeployEnv) == "" {
		return fmt.Errorf("%w: step requirements deploy_env is required", ErrInvalidStory)
	}
	for _, a := range []struct {
		name     string
		min, max int
	}{
		{"cpu", r.MinCPU, r.MaxCPU},
		{"mem_gib", r.MinMemGiB, r.MaxMemGiB},
		{"disk_gib", r.MinDiskGiB, r.MaxDiskGiB},
	} {
		if a.min < 0 || a.max < 0 {
			return fmt.Errorf("%w: %s resource bound must be non-negative", ErrInvalidStory, a.name)
		}
		if a.max != 0 && a.max < a.min {
			return fmt.Errorf("%w: %s max %d is below min %d", ErrInvalidStory, a.name, a.max, a.min)
		}
	}
	if math.IsNaN(r.GPUVRAMGiB) || math.IsInf(r.GPUVRAMGiB, 0) || r.GPUVRAMGiB < 0 {
		return fmt.Errorf("%w: invalid gpu_vram_gib %g", ErrInvalidStory, r.GPUVRAMGiB)
	}
	if r.GPU == "none" && (r.GPUVRAMGiB > 0 || r.GPUArch != "") {
		return fmt.Errorf("%w: gpu=none cannot be combined with gpu_vram_gib or gpu_arch", ErrInvalidStory)
	}
	for _, p := range r.RequiredPacks {
		if strings.TrimSpace(p) == "" || PackLabelKey(p) == "" {
			return fmt.Errorf("%w: invalid required_packs entry %q", ErrInvalidStory, p)
		}
	}
	seenBaselines := make(map[string]string, len(r.RequiredBaselines))
	for _, b := range r.RequiredBaselines {
		name, wantHash, ok := parseBaselineRequirement(b)
		if !ok {
			return fmt.Errorf("%w: invalid required_baselines entry %q", ErrInvalidStory, b)
		}
		if wantHash != "" {
			if prev, exists := seenBaselines[name]; exists && prev != wantHash {
				return fmt.Errorf("%w: conflicting required_baselines hash for %q", ErrInvalidStory, name)
			}
			seenBaselines[name] = wantHash
		}
	}
	return nil
}

// DesiredWorkerLabel is a Hatchet v1 scalar worker affinity constraint.
type DesiredWorkerLabel struct {
	StrValue   *string `json:"strValue,omitempty"`
	IntValue   *int32  `json:"intValue,omitempty"`
	Required   bool    `json:"required"`
	Comparator string  `json:"comparator"`
	Weight     *int32  `json:"weight,omitempty"`
}

// DesiredWorkerLabels renders Hatchet v1 DesiredWorkerLabels constraints for r,
// always requiring deploy_env and pressure_gate_open="true" plus optional
// nested, required_packs, required_baselines, GPU, resource floors, and extra
// required labels.
func (r StepRequirements) DesiredWorkerLabels() map[string]DesiredWorkerLabel {
	out := make(map[string]DesiredWorkerLabel)
	reqStr := func(key, val, comp string) {
		v := val
		out[key] = DesiredWorkerLabel{
			StrValue:   &v,
			Required:   true,
			Comparator: comp,
		}
	}
	reqInt := func(key string, val int32, comp string) {
		v := val
		out[key] = DesiredWorkerLabel{
			IntValue:   &v,
			Required:   true,
			Comparator: comp,
		}
	}

	if env := strings.TrimSpace(r.DeployEnv); env != "" {
		reqStr("deploy_env", env, ComparatorEqual)
	}
	reqStr("pressure_gate_open", "true", ComparatorEqual)

	if r.Nested {
		reqStr("nested", "true", ComparatorEqual)
	}
	if r.GPU != "" && r.GPU != "none" {
		if r.GPU == "any" {
			reqStr("gpu", "none", ComparatorNotEqual)
		} else {
			reqStr("gpu", r.GPU, ComparatorEqual)
		}
	}
	if r.GPUVRAMGiB > 0 {
		reqInt("gpu_vram_gib", ScaleNumericLabel(r.GPUVRAMGiB), ComparatorGreaterThanOrEqual)
	}
	if r.GPUArch != "" {
		reqStr("gpu_arch", r.GPUArch, ComparatorEqual)
	}
	if r.OS != "" {
		reqStr("os", r.OS, ComparatorEqual)
	}
	if r.Arch != "" {
		reqStr("arch", r.Arch, ComparatorEqual)
	}
	if r.Backend != "" {
		reqStr("backend", r.Backend, ComparatorEqual)
	}
	if r.MinCPU > 0 {
		reqInt("cpu", clampInt32(int64(r.MinCPU)), ComparatorGreaterThanOrEqual)
	}
	if r.MinMemGiB > 0 {
		reqInt("mem_gib", clampInt32(int64(r.MinMemGiB)), ComparatorGreaterThanOrEqual)
	}
	if r.MinDiskGiB > 0 {
		reqInt("disk_gib", clampInt32(int64(r.MinDiskGiB)), ComparatorGreaterThanOrEqual)
	}
	if r.PreferredWorkerID != "" {
		if r.StickyRequired {
			reqStr("worker_id", r.PreferredWorkerID, ComparatorEqual)
		} else {
			v := r.PreferredWorkerID
			weight := int32(100)
			out["worker_id"] = DesiredWorkerLabel{
				StrValue:   &v,
				Required:   false,
				Comparator: ComparatorEqual,
				Weight:     &weight,
			}
		}
	}
	for _, img := range sortedUniqueTrimmed(r.RequiredPacks) {
		if key := PackLabelKey(img); key != "" {
			reqStr(key, "true", ComparatorEqual)
		}
	}
	for _, spec := range sortedUniqueTrimmed(r.RequiredBaselines) {
		name, wantHash, ok := parseBaselineRequirement(spec)
		if !ok {
			continue
		}
		key := BaselineLabelKey(name)
		if wantHash != "" {
			reqStr(key, wantHash, ComparatorEqual)
		} else if _, exists := out[key]; !exists {
			reqStr(key, "", ComparatorNotEqual)
		}
	}
	for _, k := range sortedMapKeys(r.RequiredLabels) {
		if k == "" {
			continue
		}
		if _, exists := out[k]; !exists {
			reqStr(k, r.RequiredLabels[k], ComparatorEqual)
		}
	}
	return out
}

// StoryRecord is one candidate story returned by StoryLedger.ListDispatchable
// (backed by ao-control's CNPG Postgres ledger in production).
type StoryRecord struct {
	TenantID           string               `json:"tenant_id,omitempty"`
	StoryID            string               `json:"story_id"`
	WorkstreamID       string               `json:"workstream_id,omitempty"`
	Title              string               `json:"title"`
	Repository         string               `json:"repository"`
	BaseBranch         string               `json:"base_branch,omitempty"`
	Branch             string               `json:"branch,omitempty"`
	AcceptanceCriteria string               `json:"acceptance_criteria,omitempty"`
	ReviewMode         string               `json:"review_mode,omitempty"`
	RequireCI          bool                 `json:"require_ci,omitempty"`
	AutoMerge          bool                 `json:"auto_merge,omitempty"`
	MergeStrategy      string               `json:"merge_strategy,omitempty"`
	WorkClassID        string               `json:"work_class_id"`
	Trigger            workclass.Trigger    `json:"trigger,omitempty"`
	Status             string               `json:"status,omitempty"`
	DependenciesMet    *bool                `json:"dependencies_met,omitempty"`
	Attempt            int                  `json:"attempt,omitempty"`
	Retries            int                  `json:"retries,omitempty"`
	SpawnDepth         int                  `json:"spawn_depth,omitempty"`
	SpentUSD           float64              `json:"spent_usd,omitempty"`
	EstimatedUSD       float64              `json:"estimated_usd,omitempty"`
	SessionMaxTokens   int64                `json:"session_max_tokens,omitempty"`
	AllowedMCP         []string             `json:"allowed_mcp,omitempty"`
	Principal          string               `json:"principal,omitempty"`
	DelegatedBy        string               `json:"delegated_by,omitempty"`
	Approval           *ApprovalAttestation `json:"approval,omitempty"`
	HumanApproved      bool                 `json:"human_approved,omitempty"`
	ResumeSnapshotRef  string               `json:"resume_snapshot_ref,omitempty"`
	ResumeFromWorkerID string               `json:"resume_from_worker_id,omitempty"`
	RemoteDir          string               `json:"remote_dir,omitempty"`
	Repositories       []RunRepository      `json:"repositories,omitempty"`
	Requirements       *StepRequirements    `json:"requirements,omitempty"`
	Labels             map[string]string    `json:"labels,omitempty"`
	GoalID             string               `json:"goal_id,omitempty"`
	ChangeID           string               `json:"change_id,omitempty"`
}

// StoryLedger decouples the story dispatcher from SQL storage so ao-control's
// CNPG Postgres store plugs in directly.
type StoryLedger interface {
	// ListDispatchable returns stories whose status is approved/ready,
	// dependencies are satisfied, and that are not already running or delivered.
	ListDispatchable(ctx context.Context) ([]StoryRecord, error)
	// MarkDispatched records that storyID was triggered as Hatchet runID on attempt.
	MarkDispatched(ctx context.Context, storyID, runID string, attempt int) error
	// RecordDispatchFailure records a dispatch refusal or failure reason for
	// observability without silently dropping the refusal.
	RecordDispatchFailure(ctx context.Context, storyID, reason string) error
}

// StoryGetter is an optional extension of StoryLedger for direct single-story
// lookup used by POST /api/v1/dispatcher/stories/{id}. When not implemented,
// the dispatcher falls back to scanning ListDispatchable.
type StoryGetter interface {
	GetStory(ctx context.Context, storyID string) (StoryRecord, bool, error)
}

// TenantStoryGetter is an optional tenant-scoped extension of StoryLedger used
// by in-flight reconciliation when stories across multiple tenants are active.
type TenantStoryGetter interface {
	GetStoryForTenant(ctx context.Context, tenantID, storyID string) (StoryRecord, bool, error)
}

// AdvisoryLocker provides non-blocking distributed leader election (such as
// PostgreSQL pg_try_advisory_lock) so HA control-plane replicas never overlap
// dispatch ticks.
type AdvisoryLocker interface {
	TryAdvisoryLock(ctx context.Context, key int64) (release func(), acquired bool, err error)
}

// WorkClassMetrics reports live concurrency, open PR, and spend figures used
// by pkg/workclass PolicyEvaluator.CheckSpawn.
type WorkClassMetrics struct {
	ActiveRuns int
	OpenPRs    int
	SpentUSD   float64
}

// MetricsProvider supplies live per-WorkClass concurrency, open-PR, and spend
// counters. If a configured MetricsProvider returns an error, dispatch fails
// closed rather than bypassing ceilings.
type MetricsProvider interface {
	WorkClassMetrics(ctx context.Context, workClassID, repo string) (WorkClassMetrics, error)
}

// TokenMinter mints and revokes scoped per-attempt tokens for dispatched
// engineering stories. Satisfied directly by *tokens.Service.
type TokenMinter interface {
	Mint(ctx context.Context, req tokens.MintRequest) (tokens.MintResponse, error)
	Revoke(ctx context.Context, req tokens.RevokeRequest) (tokens.RevokeResponse, error)
}

var _ TokenMinter = (*tokens.Service)(nil)

// TriggerRequest carries the complete Hatchet engineering workflow trigger
// payload, including the exact StorySpec, StepRequirements, DesiredWorkerLabels,
// and minted per-attempt token.
type TriggerRequest struct {
	TenantID            string                        `json:"tenant_id,omitempty"`
	WorkflowName        string                        `json:"workflow_name"`
	WorkstreamID        string                        `json:"workstream_id"`
	StoryID             string                        `json:"story_id"`
	WorkClassID         string                        `json:"work_class_id"`
	Attempt             int                           `json:"attempt"`
	AttemptToken        string                        `json:"-"`
	TokenExpiresAt      time.Time                     `json:"token_expires_at,omitempty"`
	Spec                StorySpec                     `json:"spec"`
	Requirements        StepRequirements              `json:"requirements"`
	DesiredWorkerLabels map[string]DesiredWorkerLabel `json:"desired_worker_labels"`
	Metadata            map[string]string             `json:"metadata,omitempty"`
}

// TriggerReceipt acknowledges a triggered Hatchet engineering workflow run.
type TriggerReceipt struct {
	WorkflowRunID string `json:"workflow_run_id"`
	WorkflowName  string `json:"workflow_name"`
	Accepted      bool   `json:"accepted"`
}

// HatchetTrigger dispatches an authorized engineering story to Hatchet.
type HatchetTrigger interface {
	TriggerEngineering(ctx context.Context, req TriggerRequest) (TriggerReceipt, error)
}

// DispatchOutcome summarizes the result of evaluating and dispatching one story.
type DispatchOutcome struct {
	TenantID      string                 `json:"tenant_id,omitempty"`
	StoryID       string                 `json:"story_id"`
	WorkstreamID  string                 `json:"workstream_id,omitempty"`
	WorkClassID   string                 `json:"work_class_id,omitempty"`
	Dispatched    bool                   `json:"dispatched"`
	Skipped       bool                   `json:"skipped,omitempty"`
	WorkflowRunID string                 `json:"workflow_run_id,omitempty"`
	Attempt       int                    `json:"attempt,omitempty"`
	DenialReason  workclass.DenialReason `json:"denial_reason,omitempty"`
	Reason        string                 `json:"reason,omitempty"`
}

// TickResult summarizes one single-flight dispatch tick.
type TickResult struct {
	Skipped    bool              `json:"skipped,omitempty"`
	Evaluated  int               `json:"evaluated"`
	Dispatched int               `json:"dispatched"`
	Refused    int               `json:"refused"`
	Outcomes   []DispatchOutcome `json:"outcomes,omitempty"`
}

// NormalizeLabelSlug converts a pack image or baseline name to a lowercase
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

// PackLabelKey returns the scalar Hatchet worker label key for a smolvm pack.
func PackLabelKey(image string) string {
	slug := NormalizeLabelSlug(image)
	if slug == "" {
		return ""
	}
	return "pack_" + slug
}

// BaselineLabelKey returns the scalar Hatchet worker label key for a warm baseline.
func BaselineLabelKey(name string) string {
	slug := NormalizeLabelSlug(name)
	if slug == "" {
		return ""
	}
	return "baseline_" + slug
}

// ScaleNumericLabel converts a non-negative float metric (such as gpu_vram_gib)
// into its x100 fixed-point int32 representation for Hatchet IntValue matching.
func ScaleNumericLabel(v float64) int32 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	scaled := math.Round(v * NumericLabelScale)
	if scaled >= float64(math.MaxInt32) {
		return math.MaxInt32
	}
	if scaled <= 0 {
		return 0
	}
	return int32(scaled)
}

func clampInt32(v int64) int32 {
	if v <= 0 {
		return 0
	}
	if v >= math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(v)
}

func parseBaselineRequirement(spec string) (name, wantHash string, ok bool) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return "", "", false
	}
	rawName, rawHash, hasEq := strings.Cut(trimmed, "=")
	name = strings.TrimSpace(rawName)
	if name == "" || BaselineLabelKey(name) == "" {
		return "", "", false
	}
	if hasEq {
		wantHash = strings.TrimSpace(rawHash)
		if wantHash == "" {
			return "", "", false
		}
	}
	return name, wantHash, true
}

func validStoryID(id string) bool {
	return storyIDPattern.MatchString(id)
}

func validBranchName(branch string) bool {
	if branch == "" || strings.HasPrefix(branch, "-") || strings.HasPrefix(branch, "/") || strings.HasSuffix(branch, "/") ||
		strings.HasSuffix(branch, ".") || strings.HasSuffix(branch, ".lock") ||
		strings.Contains(branch, "..") || strings.Contains(branch, "//") || strings.Contains(branch, "@{") ||
		branch == "@" {
		return false
	}
	for _, r := range branch {
		if r <= 0x20 || r == 0x7f || strings.ContainsRune(`~^:?*[\`, r) {
			return false
		}
	}
	return true
}

func sortedUniqueTrimmed(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, raw := range items {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if _, exists := seen[s]; exists {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

func sortedMapKeys(m map[string]string) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
