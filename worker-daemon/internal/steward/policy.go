package steward

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Default planner policy guardrails applied when goals.yaml or caller policy
// omits explicit limits.
const (
	DefaultMaxSpawnsPerTick  = 3
	DefaultMaxOpenPRs        = 5
	DefaultMaxSpawnDepth     = 2
	DefaultFailureCooldown   = 1 * time.Hour
	DefaultRejectionCooldown = 24 * time.Hour
)

// Sentinel errors for policy and immutability enforcement. They wrap
// deliverable sentinel errors so Hatchet classifies them as non-retryable.
var (
	ErrArchBoundaryRequiresApproval = fmt.Errorf("%w: arch-boundary work requires signed human approval", deliverable.ErrHumanWait)
	ErrWorkClassNotAllowed          = fmt.Errorf("%w: work_class not allowed for autonomous spawn", deliverable.ErrNotAuthorized)
	ErrMaxSpawnDepthExceeded        = fmt.Errorf("%w: max_spawn_depth exceeded", deliverable.ErrNotAuthorized)
	ErrMaxOpenPRsReached            = fmt.Errorf("%w: max_open_prs cap reached", deliverable.ErrGateFailed)
	ErrProtectedPathMutation        = fmt.Errorf("%w: protected planning_store path is immutable", deliverable.ErrNotAuthorized)
	ErrInvalidSpawnRequest          = fmt.Errorf("%w: invalid spawn_workstream request", deliverable.ErrGateFailed)
)

// PlannerPolicy configures the effective anti-thrash and autonomy bounds for a
// planner-steward tick.
type PlannerPolicy struct {
	AllowedWorkClasses []WorkClass   `json:"allowed_work_classes,omitempty"`
	RequireApprovalFor []WorkClass   `json:"require_approval_for,omitempty"`
	MaxSpawnsPerTick   *int          `json:"max_spawns_per_tick,omitempty"`
	MaxOpenPRs         *int          `json:"max_open_prs,omitempty"`
	MaxSpawnDepth      *int          `json:"max_spawn_depth,omitempty"`
	FailureCooldown    time.Duration `json:"failure_cooldown,omitempty"`
	RejectionCooldown  time.Duration `json:"rejection_cooldown,omitempty"`
	DryRun             bool          `json:"dry_run,omitempty"`
}

// EffectivePlannerPolicy is the fully resolved, non-nil policy used during a
// tick after combining defaults, goals.yaml autonomy_defaults, and caller
// overrides.
type EffectivePlannerPolicy struct {
	AllowedWorkClasses []WorkClass   `json:"allowed_work_classes"`
	RequireApprovalFor []WorkClass   `json:"require_approval_for"`
	MaxSpawnsPerTick   int           `json:"max_spawns_per_tick"`
	MaxOpenPRs         int           `json:"max_open_prs"`
	MaxSpawnDepth      int           `json:"max_spawn_depth"`
	FailureCooldown    time.Duration `json:"failure_cooldown"`
	RejectionCooldown  time.Duration `json:"rejection_cooldown"`
	DryRun             bool          `json:"dry_run"`
}

// EffectivePolicy resolves node autonomy_defaults and optional caller overrides
// into concrete guardrails. WorkClassArchBoundary is unconditionally excluded
// from AllowedWorkClasses and included in RequireApprovalFor.
func (d GoalsDocument) EffectivePolicy(override PlannerPolicy) EffectivePlannerPolicy {
	eff := EffectivePlannerPolicy{
		AllowedWorkClasses: DefaultAutonomousWorkClasses(),
		RequireApprovalFor: []WorkClass{WorkClassArchBoundary},
		MaxSpawnsPerTick:   DefaultMaxSpawnsPerTick,
		MaxOpenPRs:         DefaultMaxOpenPRs,
		MaxSpawnDepth:      DefaultMaxSpawnDepth,
		FailureCooldown:    DefaultFailureCooldown,
		RejectionCooldown:  DefaultRejectionCooldown,
		DryRun:             d.AutonomyDefaults.DryRun || override.DryRun,
	}

	if len(d.AutonomyDefaults.AllowedWorkClasses) > 0 {
		eff.AllowedWorkClasses = slices.Clone(d.AutonomyDefaults.AllowedWorkClasses)
	}
	if len(override.AllowedWorkClasses) > 0 {
		eff.AllowedWorkClasses = slices.Clone(override.AllowedWorkClasses)
	}
	if len(d.AutonomyDefaults.RequireApprovalFor) > 0 {
		eff.RequireApprovalFor = append(eff.RequireApprovalFor, d.AutonomyDefaults.RequireApprovalFor...)
	}
	if len(override.RequireApprovalFor) > 0 {
		eff.RequireApprovalFor = append(eff.RequireApprovalFor, override.RequireApprovalFor...)
	}

	if d.AutonomyDefaults.MaxSpawnsPerTick != nil {
		eff.MaxSpawnsPerTick = max(0, *d.AutonomyDefaults.MaxSpawnsPerTick)
	}
	if override.MaxSpawnsPerTick != nil {
		eff.MaxSpawnsPerTick = max(0, *override.MaxSpawnsPerTick)
	}

	if d.AutonomyDefaults.MaxOpenPRs != nil {
		eff.MaxOpenPRs = max(0, *d.AutonomyDefaults.MaxOpenPRs)
	}
	if override.MaxOpenPRs != nil {
		eff.MaxOpenPRs = max(0, *override.MaxOpenPRs)
	}

	if d.AutonomyDefaults.MaxSpawnDepth != nil {
		eff.MaxSpawnDepth = max(0, *d.AutonomyDefaults.MaxSpawnDepth)
	}
	if override.MaxSpawnDepth != nil {
		eff.MaxSpawnDepth = max(0, *override.MaxSpawnDepth)
	}

	if d.AutonomyDefaults.FailureCooldown != "" {
		if dur, err := ParseDuration(d.AutonomyDefaults.FailureCooldown); err == nil {
			eff.FailureCooldown = dur
		}
	}
	if override.FailureCooldown > 0 {
		eff.FailureCooldown = override.FailureCooldown
	}

	if d.AutonomyDefaults.RejectionCooldown != "" {
		if dur, err := ParseDuration(d.AutonomyDefaults.RejectionCooldown); err == nil {
			eff.RejectionCooldown = dur
		}
	}
	if override.RejectionCooldown > 0 {
		eff.RejectionCooldown = override.RejectionCooldown
	}

	// Defense in depth: arch-boundary is NEVER autonomously allowed and ALWAYS
	// requires human approval.
	eff.RequireApprovalFor = uniqueWorkClasses(append(eff.RequireApprovalFor, WorkClassArchBoundary))
	filtered := make([]WorkClass, 0, len(eff.AllowedWorkClasses))
	for _, wc := range uniqueWorkClasses(eff.AllowedWorkClasses) {
		if wc == WorkClassArchBoundary || slices.Contains(eff.RequireApprovalFor, wc) {
			continue
		}
		filtered = append(filtered, wc)
	}
	eff.AllowedWorkClasses = filtered
	return eff
}

func uniqueWorkClasses(in []WorkClass) []WorkClass {
	seen := make(map[WorkClass]struct{}, len(in))
	out := make([]WorkClass, 0, len(in))
	for _, wc := range in {
		if wc == "" {
			continue
		}
		if _, ok := seen[wc]; ok {
			continue
		}
		seen[wc] = struct{}{}
		out = append(out, wc)
	}
	slices.Sort(out)
	return out
}

// RequiresHumanApproval reports whether a candidate slice must be batched into
// the operator inbox rather than autonomously executed.
func (p EffectivePlannerPolicy) RequiresHumanApproval(wc WorkClass, targetPaths []string) bool {
	if wc == WorkClassArchBoundary {
		return true
	}
	if slices.Contains(p.RequireApprovalFor, wc) {
		return true
	}
	return TouchesProtectedPath(targetPaths)
}

// AllowsAutonomousSpawn reports whether wc is eligible for autonomous child
// workstream dispatch under p.
func (p EffectivePlannerPolicy) AllowsAutonomousSpawn(wc WorkClass) bool {
	if wc == "" || wc == WorkClassArchBoundary {
		return false
	}
	if slices.Contains(p.RequireApprovalFor, wc) {
		return false
	}
	return slices.Contains(p.AllowedWorkClasses, wc)
}

// FingerprintInput contains the canonical identity fields of a candidate slice.
type FingerprintInput struct {
	Node        string
	GoalID      string
	ChangeID    string
	SliceKey    string
	WorkClass   WorkClass
	Repository  string
	TargetPaths []string
}

// ComputePlanFingerprint produces a stable, deterministic, URL-safe SHA-256
// fingerprint for a candidate workstream slice. Whitespace differences in
// slice_key and ordering/duplication of target_paths normalize to the same
// fingerprint.
func ComputePlanFingerprint(in FingerprintInput) string {
	h := sha256.New()
	writeField := func(label, val string) {
		_, _ = h.Write([]byte(label))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(val))
		_, _ = h.Write([]byte{0})
	}
	writeField("v", "1")
	writeField("node", strings.ToLower(strings.TrimSpace(in.Node)))
	writeField("goal", strings.TrimSpace(in.GoalID))
	writeField("change", strings.TrimSpace(in.ChangeID))
	writeField("slice", normalizeSliceKey(in.SliceKey))
	writeField("work_class", strings.ToLower(strings.TrimSpace(string(in.WorkClass))))
	writeField("repo", strings.ToLower(strings.TrimSpace(in.Repository)))

	normPaths := normalizeTargetPaths(in.TargetPaths)
	for _, tp := range normPaths {
		writeField("path", tp)
	}
	sum := h.Sum(nil)
	return "pfp-" + hex.EncodeToString(sum[:16])
}

func normalizeSliceKey(s string) string {
	fields := strings.Fields(strings.ToLower(strings.TrimSpace(s)))
	return strings.Join(fields, " ")
}

func normalizeTargetPaths(paths []string) []string {
	if len(paths) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, raw := range paths {
		cleaned := cleanSlashPath(raw)
		if cleaned == "" || cleaned == "." {
			continue
		}
		if _, ok := seen[cleaned]; ok {
			continue
		}
		seen[cleaned] = struct{}{}
		out = append(out, cleaned)
	}
	slices.Sort(out)
	return out
}

func cleanSlashPath(p string) string {
	s := strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	if s == "" {
		return ""
	}
	s = strings.TrimPrefix(s, "./")
	return path.Clean(s)
}

// ValidateMutablePlanningPath enforces the hard immutability invariant of the
// planning_store: steward workflows may never create, modify, rename, or delete
// openspec/decisions/, decisions/, keys.yaml, decision.json, allowed_signers,
// .git/, absolute paths, or parent-traversal paths.
func ValidateMutablePlanningPath(relPath string) error {
	raw := strings.TrimSpace(relPath)
	if raw == "" {
		return fmt.Errorf("%w: empty path", ErrProtectedPathMutation)
	}
	slashed := strings.ReplaceAll(raw, "\\", "/")
	if strings.HasPrefix(slashed, "/") || (len(slashed) >= 2 && slashed[1] == ':') {
		return fmt.Errorf("%w: absolute path %q is forbidden", ErrProtectedPathMutation, relPath)
	}
	cleaned := path.Clean(slashed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return fmt.Errorf("%w: path traversal %q is forbidden", ErrProtectedPathMutation, relPath)
	}
	lower := strings.ToLower(cleaned)
	segments := strings.Split(lower, "/")
	for i, seg := range segments {
		if seg == ".git" {
			return fmt.Errorf("%w: %q targets .git metadata", ErrProtectedPathMutation, relPath)
		}
		if seg == "keys.yaml" || seg == "keys.yml" || seg == "allowed_signers" || seg == "decision.json" {
			return fmt.Errorf("%w: %q targets protected trust/decision file %q", ErrProtectedPathMutation, relPath, seg)
		}
		if seg == "decisions" && (i == 0 || segments[i-1] == "openspec") {
			return fmt.Errorf("%w: %q targets protected decisions directory", ErrProtectedPathMutation, relPath)
		}
	}
	return nil
}

// TouchesProtectedPath reports whether any path in paths violates
// ValidateMutablePlanningPath (e.g. openspec/decisions/ or keys.yaml).
func TouchesProtectedPath(paths []string) bool {
	for _, p := range paths {
		if strings.TrimSpace(p) == "" {
			continue
		}
		if ValidateMutablePlanningPath(p) != nil {
			return true
		}
	}
	return false
}

// SpawnWorkstreamRequest is the policy-checked contract passed to
// spawn_workstream when planner-steward dispatches a child workstream.
type SpawnWorkstreamRequest struct {
	DeployEnv          string            `json:"deploy_env"`
	Node               string            `json:"node"`
	GoalID             string            `json:"goal_id"`
	ChangeID           string            `json:"change_id,omitempty"`
	SliceKey           string            `json:"slice_key"`
	PlanFingerprint    string            `json:"plan_fingerprint"`
	WorkClass          WorkClass         `json:"work_class"`
	Title              string            `json:"title"`
	Description        string            `json:"description,omitempty"`
	Repository         string            `json:"repository,omitempty"`
	ParentWorkstreamID string            `json:"parent_workstream_id,omitempty"`
	SpawnDepth         int               `json:"spawn_depth"`
	CurrentOpenPRs     int               `json:"current_open_prs"`
	TargetPaths        []string          `json:"target_paths,omitempty"`
	Metadata           map[string]string `json:"metadata,omitempty"`
}

// SpawnWorkstreamResult captures the created child workstream reference.
type SpawnWorkstreamResult struct {
	WorkstreamID    string    `json:"workstream_id"`
	WorkflowRunID   string    `json:"workflow_run_id,omitempty"`
	PlanFingerprint string    `json:"plan_fingerprint"`
	WorkClass       WorkClass `json:"work_class"`
}

// WorkstreamSpawner dispatches an eligible autonomous child workstream.
type WorkstreamSpawner interface {
	SpawnWorkstream(ctx context.Context, req SpawnWorkstreamRequest) (SpawnWorkstreamResult, error)
}

// PolicyCheckedSpawner wraps a WorkstreamSpawner and enforces autonomy policy
// invariants (work class allowlist, arch-boundary block, max_spawn_depth,
// max_open_prs, and required correlation fields) before delegating.
type PolicyCheckedSpawner struct {
	Policy EffectivePlannerPolicy
	Inner  WorkstreamSpawner
}

// SpawnWorkstream validates req against s.Policy before calling s.Inner.
func (s *PolicyCheckedSpawner) SpawnWorkstream(ctx context.Context, req SpawnWorkstreamRequest) (SpawnWorkstreamResult, error) {
	if s == nil || s.Inner == nil {
		return SpawnWorkstreamResult{}, errors.New("steward: spawn_workstream backend is nil")
	}
	if strings.TrimSpace(req.DeployEnv) == "" {
		return SpawnWorkstreamResult{}, fmt.Errorf("%w: deploy_env is required", ErrInvalidSpawnRequest)
	}
	if strings.TrimSpace(req.GoalID) == "" {
		return SpawnWorkstreamResult{}, fmt.Errorf("%w: goal_id is required", ErrInvalidSpawnRequest)
	}
	if strings.TrimSpace(req.PlanFingerprint) == "" {
		return SpawnWorkstreamResult{}, fmt.Errorf("%w: plan_fingerprint is required", ErrInvalidSpawnRequest)
	}
	if strings.TrimSpace(req.Title) == "" {
		return SpawnWorkstreamResult{}, fmt.Errorf("%w: title is required", ErrInvalidSpawnRequest)
	}
	if !req.WorkClass.Valid() {
		return SpawnWorkstreamResult{}, fmt.Errorf("%w: invalid work_class %q", ErrWorkClassNotAllowed, req.WorkClass)
	}
	if s.Policy.RequiresHumanApproval(req.WorkClass, req.TargetPaths) {
		return SpawnWorkstreamResult{}, fmt.Errorf("%w: goal=%s fingerprint=%s work_class=%s", ErrArchBoundaryRequiresApproval, req.GoalID, req.PlanFingerprint, req.WorkClass)
	}
	if !s.Policy.AllowsAutonomousSpawn(req.WorkClass) {
		return SpawnWorkstreamResult{}, fmt.Errorf("%w: %q", ErrWorkClassNotAllowed, req.WorkClass)
	}
	if req.SpawnDepth < 1 {
		req.SpawnDepth = 1
	}
	if req.SpawnDepth > s.Policy.MaxSpawnDepth {
		return SpawnWorkstreamResult{}, fmt.Errorf("%w: depth %d > max %d", ErrMaxSpawnDepthExceeded, req.SpawnDepth, s.Policy.MaxSpawnDepth)
	}
	if req.CurrentOpenPRs >= s.Policy.MaxOpenPRs {
		return SpawnWorkstreamResult{}, fmt.Errorf("%w: open_prs %d >= max %d", ErrMaxOpenPRsReached, req.CurrentOpenPRs, s.Policy.MaxOpenPRs)
	}
	return s.Inner.SpawnWorkstream(ctx, req)
}

// WorkflowTriggerer is the subset of *hatchet.Services needed to trigger child
// workstream workflows in Hatchet.
type WorkflowTriggerer interface {
	TriggerWorkflow(ctx context.Context, name string, input any) (string, error)
}

// HatchetWorkstreamSpawner triggers child workstream workflows through Hatchet.
type HatchetWorkstreamSpawner struct {
	Services     WorkflowTriggerer
	WorkflowName string // defaults to "engineering"
}

// SpawnWorkstream triggers the configured Hatchet workflow for req.
func (h *HatchetWorkstreamSpawner) SpawnWorkstream(ctx context.Context, req SpawnWorkstreamRequest) (SpawnWorkstreamResult, error) {
	if h == nil || h.Services == nil {
		return SpawnWorkstreamResult{}, errors.New("steward: hatchet workflow triggerer is nil")
	}
	wf := strings.TrimSpace(h.WorkflowName)
	if wf == "" {
		wf = "engineering"
	}
	runID, err := h.Services.TriggerWorkflow(ctx, wf, req)
	if err != nil {
		return SpawnWorkstreamResult{}, err
	}
	return SpawnWorkstreamResult{
		WorkstreamID:    fmt.Sprintf("%s--%s", req.GoalID, req.PlanFingerprint),
		WorkflowRunID:   runID,
		PlanFingerprint: req.PlanFingerprint,
		WorkClass:       req.WorkClass,
	}, nil
}
