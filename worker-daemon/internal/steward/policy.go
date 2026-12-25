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

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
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

var planningStoreImmutableGlobs = append(
	workclass.MandatoryProtectedPaths(),
	".git/**",
	"**/.git/**",
	"decisions/**",
	"openspec/decisions/**",
	"**/decision.json",
)

// ValidateMutablePlanningPath enforces the hard immutability invariant of the
// planning_store via pkg/workclass: steward workflows may never create, modify,
// rename, or delete openspec/decisions/, decisions/, keys.yaml, decision.json,
// allowed_signers, .git/, mandatory workclass/security boundaries, absolute
// paths, or parent-traversal paths.
func ValidateMutablePlanningPath(relPath string) error {
	raw := strings.TrimSpace(relPath)
	if raw == "" {
		return fmt.Errorf("%w: empty path", ErrProtectedPathMutation)
	}
	pat, _, matched, err := workclass.MatchAnyProtectedPath(planningStoreImmutableGlobs, raw)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrProtectedPathMutation, err)
	}
	if matched {
		return fmt.Errorf("%w: %q matches protected pattern %q", ErrProtectedPathMutation, relPath, pat)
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
	WorkflowName string // defaults to backend-scoped engineering workflow ("engineering-gvisor" / "engineering-smolvm")
}

// SpawnWorkstream triggers the configured Hatchet workflow for req, formatting
// both top-level StepEnvelope scheduling fields and the nested StorySpec under
// "input" so engineering:prepare_workspace can execute it directly.
func (h *HatchetWorkstreamSpawner) SpawnWorkstream(ctx context.Context, req SpawnWorkstreamRequest) (SpawnWorkstreamResult, error) {
	if h == nil || h.Services == nil {
		return SpawnWorkstreamResult{}, errors.New("steward: hatchet workflow triggerer is nil")
	}
	backend := resolveSpawnBackend(req)
	explicitWF := strings.TrimSpace(h.WorkflowName)
	wf := explicitWF
	if wf == "" {
		wf = hatchet.EngineeringWorkflowNameForBackend(backend)
	}
	workstreamID := fmt.Sprintf("%s--%s", req.GoalID, req.PlanFingerprint)
	payload := buildSpawnWorkstreamPayload(req, workstreamID, backend)
	runID, err := h.Services.TriggerWorkflow(ctx, wf, payload)
	if err != nil && explicitWF == "" && wf == hatchet.EngineeringWorkflowNameForBackend("smolvm") && status.Code(err) == codes.NotFound {
		runID, err = h.Services.TriggerWorkflow(ctx, hatchet.EngineeringWorkflowName, payload)
	}
	if err != nil {
		return SpawnWorkstreamResult{}, err
	}
	return SpawnWorkstreamResult{
		WorkstreamID:    workstreamID,
		WorkflowRunID:   runID,
		PlanFingerprint: req.PlanFingerprint,
		WorkClass:       req.WorkClass,
	}, nil
}

func resolveSpawnBackend(req SpawnWorkstreamRequest) string {
	if strings.EqualFold(strings.TrimSpace(req.Metadata["backend"]), "smolvm") ||
		strings.EqualFold(strings.TrimSpace(req.Metadata["nested"]), "true") {
		return "smolvm"
	}
	return "gvisor"
}

func sanitizePlannerStoryID(workstreamID string) string {
	var b strings.Builder
	b.Grow(min(len(workstreamID)+3, 128))
	for _, r := range workstreamID {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.ReplaceAll(b.String(), "..", "-")
	if out == "" || ((out[0] < 'a' || out[0] > 'z') && (out[0] < 'A' || out[0] > 'Z')) {
		out = "ws-" + out
	}
	if len(out) > 128 {
		out = out[:128]
	}
	return out
}

func buildSpawnWorkstreamPayload(req SpawnWorkstreamRequest, workstreamID, backend string) map[string]any {
	storyID := sanitizePlannerStoryID(workstreamID)
	baseBranch := strings.TrimSpace(req.Metadata["base_branch"])
	if baseBranch == "" {
		baseBranch = "main"
	}
	branch := "ao/" + storyID
	description := strings.TrimSpace(req.Description)
	if description == "" {
		description = req.Title
	}
	nestedSpec := map[string]any{
		"story_id":            storyID,
		"repository":          req.Repository,
		"base_branch":         baseBranch,
		"branch":              branch,
		"title":               req.Title,
		"description":         description,
		"acceptance_criteria": description,
		"work_class_id":       string(req.WorkClass),
		"goal_id":             req.GoalID,
		"slice_key":           req.SliceKey,
		"plan_fingerprint":    req.PlanFingerprint,
	}
	if req.ChangeID != "" {
		nestedSpec["change_id"] = req.ChangeID
	}
	if len(req.TargetPaths) > 0 {
		nestedSpec["target_paths"] = req.TargetPaths
	}
	payload := map[string]any{
		"deploy_env":       req.DeployEnv,
		"node":             req.Node,
		"workstream_id":    workstreamID,
		"story_id":         storyID,
		"branch":           branch,
		"backend":          backend,
		"nested":           backend == "smolvm",
		"goal_id":          req.GoalID,
		"slice_key":        req.SliceKey,
		"plan_fingerprint": req.PlanFingerprint,
		"work_class":       string(req.WorkClass),
		"work_class_id":    string(req.WorkClass),
		"title":            req.Title,
		"description":      description,
		"repository":       req.Repository,
		"spawn_depth":      req.SpawnDepth,
		"current_open_prs": req.CurrentOpenPRs,
		"input":            nestedSpec,
	}
	if req.ChangeID != "" {
		payload["change_id"] = req.ChangeID
	}
	if req.ParentWorkstreamID != "" {
		payload["parent_workstream_id"] = req.ParentWorkstreamID
	}
	if len(req.TargetPaths) > 0 {
		payload["target_paths"] = req.TargetPaths
	}
	if len(req.Metadata) > 0 {
		payload["metadata"] = req.Metadata
	}
	return payload
}
