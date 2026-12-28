package domain

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

// WorkstreamStatus is the lifecycle state of a runtime workstream record.
type WorkstreamStatus string

const (
	WorkstreamStatusQueued      WorkstreamStatus = "queued"
	WorkstreamStatusRunning     WorkstreamStatus = "running"
	WorkstreamStatusWaitingHITL WorkstreamStatus = "waiting_hitl"
	WorkstreamStatusCompleted   WorkstreamStatus = "completed"
	WorkstreamStatusFailed      WorkstreamStatus = "failed"
	WorkstreamStatusCancelled   WorkstreamStatus = "cancelled"
)

// IsValidWorkstreamStatus reports whether s is a valid WorkstreamStatus.
func IsValidWorkstreamStatus(s WorkstreamStatus) bool {
	switch s {
	case WorkstreamStatusQueued,
		WorkstreamStatusRunning,
		WorkstreamStatusWaitingHITL,
		WorkstreamStatusCompleted,
		WorkstreamStatusFailed,
		WorkstreamStatusCancelled:
		return true
	default:
		return false
	}
}

// IsTerminalWorkstreamStatus reports whether s represents a completed workstream.
func IsTerminalWorkstreamStatus(s WorkstreamStatus) bool {
	return s == WorkstreamStatusCompleted || s == WorkstreamStatusFailed || s == WorkstreamStatusCancelled
}

// Workstream is a live or historical runtime workstream execution record.
type Workstream struct {
	ID                 WorkstreamID
	Project            string
	PlanKey            string
	Kind               string
	Status             WorkstreamStatus
	Repository         string
	Branch             string
	PRRef              string
	WorkerHost         string
	SessionID          SessionID
	FlowID             FlowID
	ParentWorkstreamID WorkstreamID
	CurrentStage       string
	GoalID             string
	StoryID            StoryID
	Metadata           map[string]any
	CreatedAt          time.Time
	UpdatedAt          time.Time
	CompletedAt        *time.Time
}

// Validate enforces fail-closed invariants on a Workstream record.
func (w Workstream) Validate() error {
	if err := w.ID.Validate(); err != nil {
		return err
	}
	if w.Status != "" && !IsValidWorkstreamStatus(w.Status) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid workstream status %q", w.Status))
	}
	return nil
}

// ExecutionAttemptStatus is the lifecycle state of a durable ExecutionAttempt.
type ExecutionAttemptStatus string

const (
	ExecutionAttemptQueued    ExecutionAttemptStatus = "queued"
	ExecutionAttemptRunning   ExecutionAttemptStatus = "running"
	ExecutionAttemptSucceeded ExecutionAttemptStatus = "succeeded"
	ExecutionAttemptFailed    ExecutionAttemptStatus = "failed"
	ExecutionAttemptCancelled ExecutionAttemptStatus = "cancelled"
)

// IsValidExecutionAttemptStatus reports whether s is a valid ExecutionAttemptStatus.
func IsValidExecutionAttemptStatus(s ExecutionAttemptStatus) bool {
	switch s {
	case ExecutionAttemptQueued,
		ExecutionAttemptRunning,
		ExecutionAttemptSucceeded,
		ExecutionAttemptFailed,
		ExecutionAttemptCancelled:
		return true
	default:
		return false
	}
}

// IsTerminalExecutionAttemptStatus reports whether s is a terminal attempt state.
func IsTerminalExecutionAttemptStatus(s ExecutionAttemptStatus) bool {
	return s == ExecutionAttemptSucceeded || s == ExecutionAttemptFailed || s == ExecutionAttemptCancelled
}

// ExecutionAttempt records a concrete orchestrator dispatch/lease attempt for a
// Workstream, Story, or Session within a tenant.
type ExecutionAttempt struct {
	ID             string                 `json:"id"`
	WorkstreamID   WorkstreamID           `json:"workstream_id,omitempty"`
	StoryID        StoryID                `json:"story_id,omitempty"`
	SessionID      SessionID              `json:"session_id,omitempty"`
	AttemptNumber  int                    `json:"attempt_number"`
	WorkflowRunID  string                 `json:"workflow_run_id,omitempty"`
	WorkerID       string                 `json:"worker_id,omitempty"`
	SandboxRuntime string                 `json:"sandbox_runtime,omitempty"`
	WorkClass      string                 `json:"workclass,omitempty"`
	Status         ExecutionAttemptStatus `json:"status"`
	ErrorMessage   string                 `json:"error_message,omitempty"`
	Metadata       map[string]any         `json:"metadata,omitempty"`
	StartedAt      time.Time              `json:"started_at"`
	CompletedAt    *time.Time             `json:"completed_at,omitempty"`
	UpdatedAt      time.Time              `json:"updated_at"`
}

// Validate enforces fail-closed invariants on an ExecutionAttempt record.
func (a ExecutionAttempt) Validate() error {
	if strings.TrimSpace(a.ID) == "" {
		return NewError(ErrCodeValidation, "execution attempt id is required")
	}
	if a.AttemptNumber < 0 {
		return NewError(ErrCodeValidation, "execution attempt number must be non-negative")
	}
	if a.Status != "" && !IsValidExecutionAttemptStatus(a.Status) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid execution attempt status %q", a.Status))
	}
	return nil
}

// ForgeKind identifies a supported Git forge backend.
type ForgeKind string

const (
	ForgeKindGitHub  ForgeKind = "github"
	ForgeKindForgejo ForgeKind = "forgejo"
)

// IsValidForgeKind reports whether k is a supported ForgeKind.
func IsValidForgeKind(k ForgeKind) bool {
	return k == ForgeKindGitHub || k == ForgeKindForgejo
}

// DeliveryAttribution identifies how a merged PR was attributed to a story.
type DeliveryAttribution string

const (
	AttributionBranch      DeliveryAttribution = "branch"
	AttributionTrailer     DeliveryAttribution = "trailer"
	AttributionDeliveredBy DeliveryAttribution = "delivered_by"
)

// IsValidDeliveryAttribution reports whether a is a valid DeliveryAttribution.
func IsValidDeliveryAttribution(a DeliveryAttribution) bool {
	return a == AttributionBranch || a == AttributionTrailer || a == AttributionDeliveredBy
}

// DeliverySource identifies whether a delivery was ingested via webhook or poll.
type DeliverySource string

const (
	DeliverySourceWebhook DeliverySource = "webhook"
	DeliverySourcePoll    DeliverySource = "poll"
)

// IsValidDeliverySource reports whether s is a valid DeliverySource.
func IsValidDeliverySource(s DeliverySource) bool {
	return s == DeliverySourceWebhook || s == DeliverySourcePoll
}

// Delivery records a merged PR attributed to a story plan key.
type Delivery struct {
	ID             int64
	Project        string
	PlanKey        string
	ChangeName     string
	StoryID        StoryID
	ForgeKind      ForgeKind
	Repository     string
	PRNumber       int
	PRRef          string
	PRURL          string
	PRTitle        string
	HeadBranch     string
	MergeCommitSHA string
	Attribution    DeliveryAttribution
	Source         DeliverySource
	DeliveryID     string
	MergedAt       string
	RecordedAt     time.Time
	Metadata       map[string]any
}

// Validate enforces fail-closed invariants on a Delivery record.
func (d Delivery) Validate() error {
	if strings.TrimSpace(d.Repository) == "" {
		return NewError(ErrCodeValidation, "delivery repository is required")
	}
	if d.ForgeKind != "" && !IsValidForgeKind(d.ForgeKind) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid delivery forge kind %q", d.ForgeKind))
	}
	if d.Attribution != "" && !IsValidDeliveryAttribution(d.Attribution) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid delivery attribution %q", d.Attribution))
	}
	if d.Source != "" && !IsValidDeliverySource(d.Source) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid delivery source %q", d.Source))
	}
	return nil
}

// AttentionCategory partitions runtime vs projected backlog attention items.
type AttentionCategory string

const (
	AttentionCategoryRuntime AttentionCategory = "runtime"
	AttentionCategoryBacklog AttentionCategory = "backlog"
)

// IsValidAttentionCategory reports whether c is valid.
func IsValidAttentionCategory(c AttentionCategory) bool {
	return c == AttentionCategoryRuntime || c == AttentionCategoryBacklog
}

// AttentionSeverity classifies operator urgency.
type AttentionSeverity string

const (
	SeverityCritical AttentionSeverity = "critical"
	SeverityHigh     AttentionSeverity = "high"
	SeverityMedium   AttentionSeverity = "medium"
	SeverityLow      AttentionSeverity = "low"
)

// NormalizeSeverity maps operator severity aliases (including p0/p1/sev* labels)
// onto the canonical four-level scale.
func NormalizeSeverity(raw string) AttentionSeverity {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "critical", "urgent", "p0", "sev0", "sev1":
		return SeverityCritical
	case "high", "p1", "sev2":
		return SeverityHigh
	case "low", "p3", "p4", "info":
		return SeverityLow
	default:
		return SeverityMedium
	}
}

// AttentionStatus is the resolution state of an AttentionItem.
type AttentionStatus string

const (
	AttentionStatusPending  AttentionStatus = "pending"
	AttentionStatusApproved AttentionStatus = "approved"
	AttentionStatusRejected AttentionStatus = "rejected"
	AttentionStatusResolved AttentionStatus = "resolved"
)

// IsValidAttentionStatus reports whether s is valid.
func IsValidAttentionStatus(s AttentionStatus) bool {
	switch s {
	case AttentionStatusPending, AttentionStatusApproved, AttentionStatusRejected, AttentionStatusResolved:
		return true
	default:
		return false
	}
}

// DecisionMode classifies how an attention item is acted upon.
type DecisionMode string

const (
	DecisionModeRuntimeHITL   DecisionMode = "runtime_hitl"
	DecisionModeSignedGit     DecisionMode = "signed_git"
	DecisionModeInformational DecisionMode = "informational"
)

// IsValidDecisionMode reports whether m is valid.
func IsValidDecisionMode(m DecisionMode) bool {
	return m == DecisionModeRuntimeHITL || m == DecisionModeSignedGit || m == DecisionModeInformational
}

// AttentionKind identifies the specific class of human-attention inbox item.
type AttentionKind string

const (
	AttentionKindHITLGate           AttentionKind = "hitl_gate"
	AttentionKindArchBoundary       AttentionKind = "arch_boundary"
	AttentionKindReleasePromotion   AttentionKind = "release_promotion"
	AttentionKindIncidentBrief      AttentionKind = "incident_brief"
	AttentionKindEscalation         AttentionKind = "escalation"
	AttentionKindNeedsBreakdown     AttentionKind = "needs_breakdown"
	AttentionKindDraftApprovalBatch AttentionKind = "draft_approval_batch"
	AttentionKindOperatorTask       AttentionKind = "operator_task"
	AttentionKindMetalTask          AttentionKind = "metal_task"
	AttentionKindUnattachedChange   AttentionKind = "unattached_change"
	AttentionKindGoalsDrift         AttentionKind = "goals_drift"
)

// IsRuntimeAttentionKind reports whether k is a runtime human-attention kind.
func IsRuntimeAttentionKind(k AttentionKind) bool {
	switch k {
	case AttentionKindHITLGate,
		AttentionKindArchBoundary,
		AttentionKindReleasePromotion,
		AttentionKindIncidentBrief,
		AttentionKindEscalation:
		return true
	default:
		return false
	}
}

// IsBacklogAttentionKind reports whether k is a projected backlog kind.
func IsBacklogAttentionKind(k AttentionKind) bool {
	switch k {
	case AttentionKindNeedsBreakdown,
		AttentionKindDraftApprovalBatch,
		AttentionKindOperatorTask,
		AttentionKindMetalTask,
		AttentionKindUnattachedChange,
		AttentionKindGoalsDrift:
		return true
	default:
		return false
	}
}

// IsValidAttentionKind reports whether k is a recognized AttentionKind.
func IsValidAttentionKind(k AttentionKind) bool {
	return IsRuntimeAttentionKind(k) || IsBacklogAttentionKind(k)
}

// AttentionItem is an item in the unified human-attention inbox.
type AttentionItem struct {
	ID               string
	Kind             AttentionKind
	Category         AttentionCategory
	Source           string
	Severity         AttentionSeverity
	Title            string
	Summary          string
	Status           AttentionStatus
	DecisionMode     DecisionMode
	DecisionCommand  string
	WorkstreamID     WorkstreamID
	GateID           string
	Project          string
	Environment      string
	URL              string
	DedupKey         string
	Metadata         map[string]any
	CreatedAt        time.Time
	UpdatedAt        time.Time
	ResolvedAt       *time.Time
	ResolvedBy       string
	Resolution       string
	ResolutionReason string
}

// Validate enforces fail-closed invariants on an AttentionItem record.
func (a AttentionItem) Validate() error {
	if strings.TrimSpace(a.ID) == "" {
		return NewError(ErrCodeValidation, "attention item id is required")
	}
	if strings.TrimSpace(a.Title) == "" {
		return NewError(ErrCodeValidation, "attention item title is required")
	}
	if a.Kind != "" && !IsValidAttentionKind(a.Kind) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid attention item kind %q", a.Kind))
	}
	if a.Category != "" && !IsValidAttentionCategory(a.Category) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid attention item category %q", a.Category))
	}
	if a.Status != "" && !IsValidAttentionStatus(a.Status) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid attention item status %q", a.Status))
	}
	if a.DecisionMode != "" && !IsValidDecisionMode(a.DecisionMode) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid attention item decision mode %q", a.DecisionMode))
	}
	return nil
}

var severityRank = map[AttentionSeverity]int{
	SeverityCritical: 0,
	SeverityHigh:     1,
	SeverityMedium:   2,
	SeverityLow:      3,
}

var kindRank = map[AttentionKind]int{
	AttentionKindIncidentBrief:      0,
	AttentionKindEscalation:         0,
	AttentionKindHITLGate:           1,
	AttentionKindReleasePromotion:   2,
	AttentionKindArchBoundary:       3,
	AttentionKindGoalsDrift:         4,
	AttentionKindDraftApprovalBatch: 5,
	AttentionKindNeedsBreakdown:     6,
	AttentionKindOperatorTask:       7,
	AttentionKindMetalTask:          8,
	AttentionKindUnattachedChange:   9,
}

// RankAttentionItems returns a deterministically ranked copy of items matching
// the control-plane attention inbox priority order:
// 1. Pending before resolved/approved/rejected
// 2. Severity (critical -> high -> medium -> low)
// 3. Kind urgency
// 4. Oldest CreatedAt first
// 5. Lexicographic ID tie-breaker
func RankAttentionItems(items []AttentionItem) []AttentionItem {
	out := slices.Clone(items)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		aPending := 1
		if a.Status == "" || a.Status == AttentionStatusPending {
			aPending = 0
		}
		bPending := 1
		if b.Status == "" || b.Status == AttentionStatusPending {
			bPending = 0
		}
		if aPending != bPending {
			return aPending < bPending
		}
		aSev, ok := severityRank[NormalizeSeverity(string(a.Severity))]
		if !ok {
			aSev = 9
		}
		bSev, ok := severityRank[NormalizeSeverity(string(b.Severity))]
		if !ok {
			bSev = 9
		}
		if aSev != bSev {
			return aSev < bSev
		}
		aKind, ok := kindRank[AttentionKind(strings.ToLower(string(a.Kind)))]
		if !ok {
			aKind = 20
		}
		bKind, ok := kindRank[AttentionKind(strings.ToLower(string(b.Kind)))]
		if !ok {
			bKind = 20
		}
		if aKind != bKind {
			return aKind < bKind
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt)
		}
		return a.ID < b.ID
	})
	return out
}

// Escalation represents a push notification candidate derived from a newly
// created human-attention item.
type Escalation struct {
	ID            string
	Kind          AttentionKind
	Status        AttentionStatus
	Severity      AttentionSeverity
	Title         string
	Summary       string
	Source        string
	WorkstreamID  WorkstreamID
	GateID        string
	Project       string
	Environment   string
	URL           string
	DedupKey      string
	RequiresHuman *bool
	ProdReady     *bool
	CreatedAt     time.Time
}

// Validate enforces fail-closed invariants on an Escalation record.
func (e Escalation) Validate() error {
	if strings.TrimSpace(e.ID) == "" && strings.TrimSpace(e.GateID) == "" && e.WorkstreamID.IsEmpty() {
		return NewError(ErrCodeValidation, "escalation requires id, gate_id, or workstream_id")
	}
	if e.Kind != "" && !IsValidAttentionKind(e.Kind) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid escalation kind %q", e.Kind))
	}
	if e.Status != "" && !IsValidAttentionStatus(e.Status) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid escalation status %q", e.Status))
	}
	return nil
}

var nonProdEnvironments = map[string]struct{}{
	"dev":         {},
	"development": {},
	"local":       {},
	"preview":     {},
	"stage":       {},
	"staging":     {},
	"test":        {},
	"qa":          {},
}

// EffectiveDedupKey returns the deterministic deduplication key for e.
func (e Escalation) EffectiveDedupKey() string {
	if explicit := strings.TrimSpace(e.DedupKey); explicit != "" {
		return explicit
	}
	kind := strings.ToLower(strings.TrimSpace(string(e.Kind)))
	if kind == "" {
		kind = "unknown"
	}
	id := strings.TrimSpace(e.ID)
	if id == "" {
		id = strings.TrimSpace(e.GateID)
	}
	if id != "" {
		return kind + ":" + id
	}
	return kind + ":" + string(e.WorkstreamID.Normalized()) + ":" + strings.TrimSpace(e.Title)
}

// ShouldNotify enforces the strict escalation notification filter: only newly
// created pending human-attention items (and production release promotions)
// trigger outbound operator notifications.
func (e Escalation) ShouldNotify(event string) (bool, string) {
	if strings.ToLower(strings.TrimSpace(event)) != "created" {
		return false, "not_created_event"
	}
	status := e.Status
	if status == "" {
		status = AttentionStatusPending
	}
	if status != AttentionStatusPending {
		return false, "not_pending"
	}
	if e.RequiresHuman != nil && !*e.RequiresHuman {
		return false, "does_not_require_human"
	}
	if !IsRuntimeAttentionKind(e.Kind) {
		return false, "not_attention_kind"
	}
	if e.Kind == AttentionKindReleasePromotion {
		if e.ProdReady != nil && !*e.ProdReady {
			return false, "not_prod_promotion"
		}
		env := strings.ToLower(strings.TrimSpace(e.Environment))
		if _, isNonProd := nonProdEnvironments[env]; env != "" && isNonProd {
			return false, "not_prod_promotion"
		}
	}
	return true, "human_attention"
}

// GoalStatus is the lifecycle state of an operator goal.
type GoalStatus string

const (
	GoalStatusActive    GoalStatus = "active"
	GoalStatusPaused    GoalStatus = "paused"
	GoalStatusCompleted GoalStatus = "completed"
	GoalStatusCancelled GoalStatus = "cancelled"
)

// IsValidGoalStatus reports whether s is a canonical GoalStatus.
func IsValidGoalStatus(s GoalStatus) bool {
	switch s {
	case GoalStatusActive, GoalStatusPaused, GoalStatusCompleted, GoalStatusCancelled:
		return true
	default:
		return false
	}
}

// Goal represents a prioritized operator objective tracked in ao_goals.
type Goal struct {
	ID           string
	Title        string
	Description  string
	Status       GoalStatus
	Priority     int
	Project      string
	Tags         []string
	CreatedBy    string
	CreatedAt    time.Time
	UpdatedAt    time.Time
	StatusReason string
}

// Validate enforces fail-closed invariants on a Goal record.
func (g Goal) Validate() error {
	if strings.TrimSpace(g.ID) == "" {
		return NewError(ErrCodeValidation, "goal id is required")
	}
	if strings.TrimSpace(g.Title) == "" {
		return NewError(ErrCodeValidation, "goal title is required")
	}
	if g.Status != "" && !IsValidGoalStatus(g.Status) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid goal status %q", g.Status))
	}
	return nil
}

// GateAudit records a resolved runtime HITL gate audit row in ao_gate_audit.
type GateAudit struct {
	ID        int64
	GateID    string
	Decision  ApprovalDecision
	ActorKey  string
	ActorName string
	Reason    string
	Comment   string
	CreatedAt time.Time
}

// Validate enforces fail-closed invariants on a GateAudit row.
func (g GateAudit) Validate() error {
	if strings.TrimSpace(g.GateID) == "" {
		return NewError(ErrCodeValidation, "gate audit gate_id is required")
	}
	if !IsValidApprovalDecision(g.Decision) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid gate audit decision %q", g.Decision))
	}
	return nil
}

// ForgeSyncState tracks incremental poll cursor and webhook metadata for one
// (forge_kind, repository) pair.
type ForgeSyncState struct {
	ForgeKind       ForgeKind
	Repository      string
	CursorUpdatedAt string
	LastPRNumber    int
	LastDeliveryID  string
	LastWebhookAt   *time.Time
	LastPollAt      *time.Time
	LastError       string
	SyncedCount     int
	UpdatedAt       time.Time
}

// Validate enforces fail-closed invariants on a ForgeSyncState record.
func (f ForgeSyncState) Validate() error {
	if !IsValidForgeKind(f.ForgeKind) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid forge sync forge_kind %q", f.ForgeKind))
	}
	if strings.TrimSpace(f.Repository) == "" {
		return NewError(ErrCodeValidation, "forge sync repository is required")
	}
	return nil
}

// ForgeWebhookEvent records a processed forge webhook delivery for replay
// deduplication.
type ForgeWebhookEvent struct {
	ForgeKind     ForgeKind
	DeliveryID    string
	EventType     string
	Repository    string
	PayloadSHA256 string
	Status        string
	ReceivedAt    time.Time
}

// Validate enforces fail-closed invariants on a ForgeWebhookEvent record.
func (e ForgeWebhookEvent) Validate() error {
	if !IsValidForgeKind(e.ForgeKind) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid forge webhook forge_kind %q", e.ForgeKind))
	}
	if strings.TrimSpace(e.DeliveryID) == "" {
		return NewError(ErrCodeValidation, "forge webhook delivery_id is required")
	}
	return nil
}

// HITLApprovalStatus is the lifecycle state of a durable pending HITL approval.
type HITLApprovalStatus string

const (
	HITLApprovalPending  HITLApprovalStatus = "pending"
	HITLApprovalApproved HITLApprovalStatus = "approved"
	HITLApprovalRejected HITLApprovalStatus = "rejected"
)

// IsValidHITLApprovalStatus reports whether s is valid.
func IsValidHITLApprovalStatus(s HITLApprovalStatus) bool {
	return s == HITLApprovalPending || s == HITLApprovalApproved || s == HITLApprovalRejected
}

// HITLApproval persists deferred arch-boundary or protected-path spawn requests
// in CNPG Postgres (replacing in-memory approval storage across restarts).
type HITLApproval struct {
	ID                 string
	Status             HITLApprovalStatus
	RequestedWorkClass string
	CallerWorkClass    string
	CallerWorker       string
	CallerJob          string
	ParentWorkstreamID WorkstreamID
	ChildSpawnDepth    int
	Repository         string
	Title              string
	Description        string
	TargetPaths        []string
	DenialReason       string
	Message            string
	Violations         []map[string]any
	Correlation        map[string]any
	ResolvedBy         string
	Resolution         string
	ResolutionReason   string
	ApprovalAuditID    *int64
	CreatedAt          time.Time
	UpdatedAt          time.Time
	ResolvedAt         *time.Time
}

// Validate enforces fail-closed invariants on a HITLApproval record.
func (h HITLApproval) Validate() error {
	if strings.TrimSpace(h.ID) == "" {
		return NewError(ErrCodeValidation, "hitl approval id is required")
	}
	if h.Status != "" && !IsValidHITLApprovalStatus(h.Status) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid hitl approval status %q", h.Status))
	}
	if h.ChildSpawnDepth < 0 {
		return NewError(ErrCodeValidation, "hitl approval child_spawn_depth must be non-negative")
	}
	return nil
}
