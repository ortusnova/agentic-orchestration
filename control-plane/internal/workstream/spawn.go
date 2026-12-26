package workstream

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// DefaultAllowedCallerWorkClasses are the steward/triage WorkClasses permitted
// to invoke spawn_workstream by default.
var DefaultAllowedCallerWorkClasses = []string{
	workclass.PresetPlannerSteward,
	workclass.PresetOpsTriage,
}

// CallerIdentity is the control-plane-authenticated identity of a workstream
// session invoking spawn_workstream. Its WorkstreamID, WorkClass, and
// SpawnDepth come from control-plane token introspection, never from untrusted guest
// arguments.
type CallerIdentity struct {
	TenantID     string `json:"tenant_id,omitempty"`
	Worker       string
	Job          string
	Attempt      uint64
	Flow         string
	WorkstreamID string
	WorkClass    string
	SpawnDepth   int
	AllowedMCP   []string
}

// EffectiveWorkstreamID returns the authoritative workstream ID for the caller,
// falling back to Job when WorkstreamID is empty.
func (c CallerIdentity) EffectiveWorkstreamID() string {
	if ws := strings.TrimSpace(c.WorkstreamID); ws != "" {
		return ws
	}
	return strings.TrimSpace(c.Job)
}

// WorkClassMetrics reports live active run and open PR counts for a WorkClass.
type WorkClassMetrics struct {
	ActiveRuns int
	OpenPRs    int
}

// RuntimeStateProvider supplies live concurrency and open-PR counts used by
// PolicyEvaluator.CheckSpawn.
type RuntimeStateProvider interface {
	WorkClassMetrics(ctx context.Context, workClassID, repo string) (WorkClassMetrics, error)
}

// SpawnRecorder is an optional extension of RuntimeStateProvider that updates
// local active-run accounting when a child workstream is submitted or ends.
type SpawnRecorder interface {
	RecordSpawn(workstreamID, workClassID string)
	RecordComplete(workstreamID string)
}

// TenantSpawnRecorder is the tenant-scoped extension of SpawnRecorder so
// concurrent runs in different tenants never collide or starve each other.
type TenantSpawnRecorder interface {
	RecordSpawnForTenant(tenantID, workstreamID, workClassID string)
	RecordCompleteForTenant(tenantID, workstreamID string)
}

type runtimeTenantKey struct {
	tenantID string
	key      string
}

func normalizeRuntimeTenant(tid string) string {
	if clean := strings.TrimSpace(tid); clean != "" {
		return clean
	}
	return DefaultTenantID
}

// InMemoryRuntimeState is a thread-safe RuntimeStateProvider + SpawnRecorder +
// TenantSpawnRecorder tracking active child runs and open PR counts per
// (tenant_id, workclass_id).
type InMemoryRuntimeState struct {
	mu           sync.Mutex
	activeByWS   map[runtimeTenantKey]string // (tenant_id, workstream_id) -> workclass_id
	activeByWC   map[runtimeTenantKey]int
	openPRsByWC  map[runtimeTenantKey]int
	openPRsTotal map[string]int
}

// NewInMemoryRuntimeState creates an initialized InMemoryRuntimeState.
func NewInMemoryRuntimeState() *InMemoryRuntimeState {
	return &InMemoryRuntimeState{
		activeByWS:   make(map[runtimeTenantKey]string),
		activeByWC:   make(map[runtimeTenantKey]int),
		openPRsByWC:  make(map[runtimeTenantKey]int),
		openPRsTotal: make(map[string]int),
	}
}

// WorkClassMetrics returns current active runs and open PRs for workClassID
// scoped to TenantIDFromContext(ctx) (defaulting to DefaultTenantID).
func (s *InMemoryRuntimeState) WorkClassMetrics(ctx context.Context, workClassID, _ string) (WorkClassMetrics, error) {
	tid := normalizeRuntimeTenant(TenantIDFromContext(ctx))
	s.mu.Lock()
	defer s.mu.Unlock()
	k := runtimeTenantKey{tenantID: tid, key: workClassID}
	openPRs := max(s.openPRsByWC[k], s.openPRsTotal[tid])
	return WorkClassMetrics{
		ActiveRuns: s.activeByWC[k],
		OpenPRs:    openPRs,
	}, nil
}

// RecordSpawn records a newly spawned active workstream in DefaultTenantID.
func (s *InMemoryRuntimeState) RecordSpawn(workstreamID, workClassID string) {
	s.RecordSpawnForTenant(DefaultTenantID, workstreamID, workClassID)
}

// RecordSpawnForTenant records a newly spawned active workstream for tenantID.
func (s *InMemoryRuntimeState) RecordSpawnForTenant(tenantID, workstreamID, workClassID string) {
	tid := normalizeRuntimeTenant(tenantID)
	s.mu.Lock()
	defer s.mu.Unlock()
	wsKey := runtimeTenantKey{tenantID: tid, key: workstreamID}
	if _, exists := s.activeByWS[wsKey]; exists {
		return
	}
	s.activeByWS[wsKey] = workClassID
	s.activeByWC[runtimeTenantKey{tenantID: tid, key: workClassID}]++
}

// RecordComplete marks a workstream as finished and releases its active run
// slot in DefaultTenantID (or the unique tenant holding workstreamID).
func (s *InMemoryRuntimeState) RecordComplete(workstreamID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defKey := runtimeTenantKey{tenantID: DefaultTenantID, key: workstreamID}
	if wc, ok := s.activeByWS[defKey]; ok {
		delete(s.activeByWS, defKey)
		s.decrementWCLocked(DefaultTenantID, wc)
		return
	}
	var matchKey runtimeTenantKey
	matches := 0
	for k := range s.activeByWS {
		if k.key == workstreamID {
			matchKey = k
			matches++
		}
	}
	if matches == 1 {
		wc := s.activeByWS[matchKey]
		delete(s.activeByWS, matchKey)
		s.decrementWCLocked(matchKey.tenantID, wc)
	}
}

// RecordCompleteForTenant marks a workstream as finished in tenantID and
// releases its active run slot.
func (s *InMemoryRuntimeState) RecordCompleteForTenant(tenantID, workstreamID string) {
	tid := normalizeRuntimeTenant(tenantID)
	s.mu.Lock()
	defer s.mu.Unlock()
	wsKey := runtimeTenantKey{tenantID: tid, key: workstreamID}
	wc, ok := s.activeByWS[wsKey]
	if !ok {
		return
	}
	delete(s.activeByWS, wsKey)
	s.decrementWCLocked(tid, wc)
}

func (s *InMemoryRuntimeState) decrementWCLocked(tenantID, workClassID string) {
	wcKey := runtimeTenantKey{tenantID: tenantID, key: workClassID}
	if s.activeByWC[wcKey] > 1 {
		s.activeByWC[wcKey]--
	} else {
		delete(s.activeByWC, wcKey)
	}
}

// SetActiveRuns sets the active run count for workClassID in DefaultTenantID.
func (s *InMemoryRuntimeState) SetActiveRuns(workClassID string, count int) {
	s.SetActiveRunsForTenant(DefaultTenantID, workClassID, count)
}

// SetActiveRunsForTenant sets the active run count for (tenantID, workClassID).
func (s *InMemoryRuntimeState) SetActiveRunsForTenant(tenantID, workClassID string, count int) {
	tid := normalizeRuntimeTenant(tenantID)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.activeByWC[runtimeTenantKey{tenantID: tid, key: workClassID}] = count
}

// SetOpenPRs sets the open PR count for workClassID in DefaultTenantID.
func (s *InMemoryRuntimeState) SetOpenPRs(workClassID string, count int) {
	s.SetOpenPRsForTenant(DefaultTenantID, workClassID, count)
}

// SetOpenPRsForTenant sets the open PR count for (tenantID, workClassID).
func (s *InMemoryRuntimeState) SetOpenPRsForTenant(tenantID, workClassID string, count int) {
	tid := normalizeRuntimeTenant(tenantID)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.openPRsByWC[runtimeTenantKey{tenantID: tid, key: workClassID}] = count
}

// BudgetSnapshot reports remaining cp-egress LLM budget and block status for a
// workstream/job.
type BudgetSnapshot struct {
	WorkstreamID string  `json:"workstream_id"`
	SpentUSD     float64 `json:"spent_usd"`
	LimitUSD     float64 `json:"limit_usd"`
	RemainingUSD float64 `json:"remaining_usd"`
	TotalTokens  int64   `json:"total_tokens"`
	LimitTokens  int64   `json:"limit_tokens"`
	Blocked      bool    `json:"blocked"`
	StopReason   string  `json:"stop_reason,omitempty"`
}

// BudgetProvider queries cp-egress spend and remaining quota ceilings for a
// workstream.
type BudgetProvider interface {
	WorkstreamBudget(ctx context.Context, workstreamID, job string) (BudgetSnapshot, error)
}

// PendingApprovalStore persists arch-boundary / protected-path spawn requests
// that were converted into pending human approval items rather than executed.
type PendingApprovalStore interface {
	Create(ctx context.Context, item PendingApproval) (PendingApproval, error)
	List(ctx context.Context) []PendingApproval
	Get(ctx context.Context, id string) (PendingApproval, bool)
}

// InMemoryApprovalStore is a thread-safe PendingApprovalStore.
type InMemoryApprovalStore struct {
	mu    sync.Mutex
	order []string
	items map[string]PendingApproval
}

// NewInMemoryApprovalStore creates an initialized InMemoryApprovalStore.
func NewInMemoryApprovalStore() *InMemoryApprovalStore {
	return &InMemoryApprovalStore{
		items: make(map[string]PendingApproval),
	}
}

// Create stores item and returns the saved copy.
func (s *InMemoryApprovalStore) Create(ctx context.Context, item PendingApproval) (PendingApproval, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item.ID == "" {
		item.ID = "apr-" + randomID()
	}
	if strings.TrimSpace(item.TenantID) == "" {
		item.TenantID = TenantIDFromContext(ctx)
	}
	if item.Status == "" {
		item.Status = ApprovalStatusPending
	}
	item.TargetPaths = slices.Clone(item.TargetPaths)
	item.Violations = slices.Clone(item.Violations)
	if _, exists := s.items[item.ID]; !exists {
		s.order = append(s.order, item.ID)
	}
	s.items[item.ID] = item
	return item, nil
}

// List returns pending approvals in insertion order, filtered to TenantIDFromContext(ctx)
// when a verified tenant context is attached.
func (s *InMemoryApprovalStore) List(ctx context.Context) []PendingApproval {
	s.mu.Lock()
	defer s.mu.Unlock()
	tenantID := TenantIDFromContext(ctx)
	out := make([]PendingApproval, 0, len(s.order))
	for _, id := range s.order {
		item := s.items[id]
		if tenantID != "" && item.TenantID != tenantID {
			continue
		}
		item.TargetPaths = slices.Clone(item.TargetPaths)
		item.Violations = slices.Clone(item.Violations)
		out = append(out, item)
	}
	return out
}

// Get retrieves a pending approval item by ID, enforcing tenant isolation when
// TenantIDFromContext(ctx) is non-empty.
func (s *InMemoryApprovalStore) Get(ctx context.Context, id string) (PendingApproval, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[id]
	if !ok {
		return PendingApproval{}, false
	}
	if tenantID := TenantIDFromContext(ctx); tenantID != "" && item.TenantID != tenantID {
		return PendingApproval{}, false
	}
	item.TargetPaths = slices.Clone(item.TargetPaths)
	item.Violations = slices.Clone(item.Violations)
	return item, true
}

// SignedApprovalVerifier checks server-side whether a signed human approval
// exists in the planning store for req. Nil fails closed (always false).
type SignedApprovalVerifier func(ctx context.Context, caller CallerIdentity, req SpawnWorkstreamRequest) (bool, error)

// SpawnWorkstreamRequest is the parsed request payload of the spawn_workstream
// MCP tool.
type SpawnWorkstreamRequest struct {
	WorkClass           string            `json:"workclass"`
	Title               string            `json:"title"`
	Description         string            `json:"description,omitempty"`
	Repo                string            `json:"repo,omitempty"`
	GoalID              string            `json:"goal_id,omitempty"`
	ChangeID            string            `json:"change_id,omitempty"`
	SliceKey            string            `json:"slice_key,omitempty"`
	PlanFingerprint     string            `json:"plan_fingerprint,omitempty"`
	TargetPaths         []string          `json:"target_paths,omitempty"`
	EstimatedUSD        float64           `json:"estimated_usd,omitempty"`
	Trigger             string            `json:"trigger,omitempty"`
	SignedApproval      bool              `json:"signed_approval,omitempty"`
	ParentWorkstreamID  string            `json:"parent_workstream_id,omitempty"`
	RequestedSpawnDepth *int              `json:"spawn_depth,omitempty"`
	CorrelationID       string            `json:"correlation_id,omitempty"`
	WorkflowName        string            `json:"workflow_name,omitempty"`
	Metadata            map[string]string `json:"metadata,omitempty"`
	Input               map[string]any    `json:"input,omitempty"`
}

// SpawnWorkstreamResponse is the structured success response of spawn_workstream.
type SpawnWorkstreamResponse struct {
	TenantID           string            `json:"tenant_id,omitempty"`
	Status             string            `json:"status"`
	WorkstreamID       string            `json:"workstream_id"`
	ParentWorkstreamID string            `json:"parent_workstream_id"`
	SpawnDepth         int               `json:"spawn_depth"`
	WorkClassID        string            `json:"workclass_id"`
	DeliverableAdapter string            `json:"deliverable_adapter"`
	WorkflowName       string            `json:"workflow_name"`
	WorkflowRunID      string            `json:"workflow_run_id,omitempty"`
	EventID            string            `json:"event_id,omitempty"`
	Correlation        CorrelationMeta   `json:"correlation"`
	Metadata           map[string]string `json:"metadata"`
}

// SpawnerConfig configures the policy-checked child workstream spawner.
type SpawnerConfig struct {
	Policy                   *workclass.PolicyEvaluator
	WorkClassResolver        func(ctx context.Context, tenantID string) (*workclass.Catalog, error)
	OnWorkstreamSpawned      func(ctx context.Context, resp SpawnWorkstreamResponse, req SpawnWorkstreamRequest)
	Submitter                WorkstreamSubmitter
	Emitter                  HatchetEventEmitter
	RuntimeState             RuntimeStateProvider
	Budget                   BudgetProvider
	Approvals                PendingApprovalStore
	AllowedCallerWorkClasses []string
	CallerTargetAllowlist    map[string][]string
	VerifySignedApproval     SignedApprovalVerifier
	MultiTenant              bool
	DefaultTenantID          string
	DeployEnv                string
	Now                      func() time.Time
	Logger                   *slog.Logger
}

// Spawner enforces WorkClass trigger, path, depth, PR, concurrency, and
// cp-egress budget policies before stamping lineage metadata and submitting
// child workstreams into Hatchet.
type Spawner struct {
	policy                *workclass.PolicyEvaluator
	workClassResolver     func(ctx context.Context, tenantID string) (*workclass.Catalog, error)
	onWorkstreamSpawned   func(ctx context.Context, resp SpawnWorkstreamResponse, req SpawnWorkstreamRequest)
	submitter             WorkstreamSubmitter
	runtimeState          RuntimeStateProvider
	budget                BudgetProvider
	approvals             PendingApprovalStore
	allowedCallers        []string
	callerTargetAllowlist map[string][]string
	verifySigned          SignedApprovalVerifier
	multiTenant           bool
	defaultTenantID       string
	deployEnv             string
	nowFn                 func() time.Time
	log                   *slog.Logger
	redactor              *secretRedactor

	mu             sync.Mutex
	inFlightSpawns map[runtimeTenantKey]int
}

// NewSpawner constructs a Spawner from cfg.
func NewSpawner(cfg SpawnerConfig) *Spawner {
	submitter := cfg.Submitter
	if submitter == nil && cfg.Emitter != nil {
		submitter = EventWorkstreamSubmitter{Emitter: cfg.Emitter}
	}
	runtimeState := cfg.RuntimeState
	if runtimeState == nil {
		runtimeState = NewInMemoryRuntimeState()
	}
	approvals := cfg.Approvals
	if approvals == nil {
		approvals = NewInMemoryApprovalStore()
	}
	allowedCallers := slices.Clone(cfg.AllowedCallerWorkClasses)
	if len(allowedCallers) == 0 {
		allowedCallers = slices.Clone(DefaultAllowedCallerWorkClasses)
	}
	var targetAllow map[string][]string
	if len(cfg.CallerTargetAllowlist) > 0 {
		targetAllow = make(map[string][]string, len(cfg.CallerTargetAllowlist))
		for k, v := range cfg.CallerTargetAllowlist {
			targetAllow[k] = slices.Clone(v)
		}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	var secrets []string
	if hc, ok := submitter.(interface{ SecretValues() []string }); ok {
		secrets = append(secrets, hc.SecretValues()...)
	}
	if hc, ok := cfg.Emitter.(interface{ SecretValues() []string }); ok {
		secrets = append(secrets, hc.SecretValues()...)
	}

	return &Spawner{
		policy:                cfg.Policy,
		workClassResolver:     cfg.WorkClassResolver,
		onWorkstreamSpawned:   cfg.OnWorkstreamSpawned,
		submitter:             submitter,
		runtimeState:          runtimeState,
		budget:                cfg.Budget,
		approvals:             approvals,
		allowedCallers:        allowedCallers,
		callerTargetAllowlist: targetAllow,
		verifySigned:          cfg.VerifySignedApproval,
		multiTenant:           cfg.MultiTenant,
		defaultTenantID:       strings.TrimSpace(cfg.DefaultTenantID),
		deployEnv:             strings.TrimSpace(cfg.DeployEnv),
		nowFn:                 nowFn,
		log:                   log,
		redactor:              newSecretRedactor(secrets...),
		inFlightSpawns:        make(map[runtimeTenantKey]int),
	}
}

// PendingApprovals returns the underlying PendingApprovalStore.
func (s *Spawner) PendingApprovals() PendingApprovalStore {
	if s == nil {
		return nil
	}
	return s.approvals
}

// RuntimeState returns the underlying RuntimeStateProvider.
func (s *Spawner) RuntimeState() RuntimeStateProvider {
	if s == nil {
		return nil
	}
	return s.runtimeState
}

// Spawn validates caller authority, WorkClass policy, caps, and cp-egress
// budget fail-closed, stamps parent-child lineage and correlation metadata,
// and submits the child workstream into Hatchet.
func (s *Spawner) Spawn(ctx context.Context, caller CallerIdentity, req SpawnWorkstreamRequest) (SpawnWorkstreamResponse, *TypedError) {
	if s == nil || s.policy == nil || s.policy.Catalog() == nil {
		return SpawnWorkstreamResponse{}, newTypedError(http.StatusServiceUnavailable, ErrCodePolicyUnavailable, "workclass policy catalog is not loaded; refusing spawn fail-closed")
	}
	if s.submitter == nil {
		return SpawnWorkstreamResponse{}, newTypedError(http.StatusServiceUnavailable, ErrCodeSubmitFailed, "hatchet workstream submitter is not configured")
	}

	// 1. Validate authenticated caller authority (fail-closed).
	candidateTenant := strings.TrimSpace(caller.TenantID)
	if candidateTenant == "" {
		candidateTenant = TenantIDFromContext(ctx)
	}
	tenantID, ok := resolveTenantID(candidateTenant, s.multiTenant, s.defaultTenantID)
	if !ok {
		return SpawnWorkstreamResponse{}, newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "caller token lacks required tenant_id")
	}
	caller.TenantID = tenantID
	ctx = ContextWithTenantID(ctx, tenantID)

	eval := s.policy
	if s.workClassResolver != nil {
		tenantCat, err := s.workClassResolver(ctx, tenantID)
		if err != nil {
			return SpawnWorkstreamResponse{}, newTypedError(http.StatusServiceUnavailable, ErrCodePolicyUnavailable, "failed to resolve tenant workclass policy catalog")
		}
		if tenantCat != nil {
			eval = workclass.NewPolicyEvaluator(tenantCat)
		}
	}

	parentWS := caller.EffectiveWorkstreamID()
	callerWCID := strings.TrimSpace(caller.WorkClass)
	if parentWS == "" || callerWCID == "" {
		return SpawnWorkstreamResponse{}, newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "caller token lacks authoritative workclass or workstream_id")
	}
	if caller.SpawnDepth < 0 {
		return SpawnWorkstreamResponse{}, newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "caller token carries negative spawn_depth")
	}
	if !slices.Contains(s.allowedCallers, callerWCID) {
		return SpawnWorkstreamResponse{}, &TypedError{
			Code:        ErrCodeUnauthorizedCaller,
			HTTPStatus:  http.StatusForbidden,
			Message:     fmt.Sprintf("caller workclass %q is not authorized to invoke spawn_workstream", callerWCID),
			WorkClassID: callerWCID,
		}
	}
	callerWC, ok := eval.Catalog().Get(callerWCID)
	if !ok {
		return SpawnWorkstreamResponse{}, &TypedError{
			Code:         ErrCodeUnauthorizedCaller,
			HTTPStatus:   http.StatusForbidden,
			Message:      fmt.Sprintf("caller workclass %q is not in the loaded policy catalog", callerWCID),
			WorkClassID:  callerWCID,
			DenialReason: workclass.ReasonUnknownWorkClass,
		}
	}

	// 2. Validate request arguments and reject lineage/trigger spoofing.
	targetID := strings.TrimSpace(req.WorkClass)
	if targetID == "" {
		return SpawnWorkstreamResponse{}, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "workclass is required")
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		return SpawnWorkstreamResponse{}, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "title is required")
	}
	if math.IsNaN(req.EstimatedUSD) || math.IsInf(req.EstimatedUSD, 0) || req.EstimatedUSD < 0 {
		return SpawnWorkstreamResponse{}, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "estimated_usd must be finite and >= 0")
	}
	if reqParent := strings.TrimSpace(req.ParentWorkstreamID); reqParent != "" && reqParent != parentWS {
		return SpawnWorkstreamResponse{}, &TypedError{
			Code:        ErrCodePrivilegeEscalation,
			HTTPStatus:  http.StatusForbidden,
			Message:     fmt.Sprintf("parent_workstream_id %q does not match authenticated caller workstream %q", reqParent, parentWS),
			WorkClassID: targetID,
		}
	}
	childDepth := caller.SpawnDepth + 1
	if req.RequestedSpawnDepth != nil && *req.RequestedSpawnDepth < childDepth {
		return SpawnWorkstreamResponse{}, &TypedError{
			Code:        ErrCodePrivilegeEscalation,
			HTTPStatus:  http.StatusForbidden,
			Message:     fmt.Sprintf("requested spawn_depth %d cannot undercut parent depth + 1 (%d)", *req.RequestedSpawnDepth, childDepth),
			WorkClassID: targetID,
		}
	}
	if rawTrig := strings.TrimSpace(req.Trigger); rawTrig != "" && workclass.Trigger(rawTrig) != workclass.TriggerSpawned {
		return SpawnWorkstreamResponse{}, &TypedError{
			Code:         ErrCodePrivilegeEscalation,
			HTTPStatus:   http.StatusForbidden,
			Message:      fmt.Sprintf("spawn_workstream callers cannot assert trigger %q (must be %q)", rawTrig, workclass.TriggerSpawned),
			WorkClassID:  targetID,
			DenialReason: workclass.ReasonTriggerNotAllowed,
		}
	}

	targetWC, ok := eval.Catalog().Get(targetID)
	if !ok {
		return SpawnWorkstreamResponse{}, &TypedError{
			Code:         ErrCodeUnknownWorkClass,
			HTTPStatus:   http.StatusForbidden,
			Message:      fmt.Sprintf("unknown target workclass %q", targetID),
			WorkClassID:  targetID,
			DenialReason: workclass.ReasonUnknownWorkClass,
		}
	}

	now := s.nowFn().UTC()
	corrID := firstNonEmpty(req.CorrelationID, "corr-"+randomID())
	repo := strings.TrimSpace(req.Repo)

	// 3. Enforce arch-boundary signed approval invariant BEFORE execution:
	//    attempts to spawn arch-boundary or touch protected_paths without
	//    server-verified signed approval are converted into pending human
	//    approval items rather than executed.
	serverSignedApproved := false
	if s.verifySigned != nil {
		verified, err := s.verifySigned(ctx, caller, req)
		if err != nil {
			return SpawnWorkstreamResponse{}, newTypedError(http.StatusServiceUnavailable, ErrCodeStateUnavailable, "failed to verify signed approval state")
		}
		serverSignedApproved = verified
	}

	if targetID == workclass.PresetArchBoundary && !serverSignedApproved {
		return s.deferToPendingApproval(ctx, caller, targetWC, req, parentWS, childDepth, corrID, now,
			workclass.ReasonSignedApprovalReq,
			fmt.Sprintf("workclass %q requires verified signed human approval; converted to pending human approval item instead of executing", targetID),
			nil)
	}

	if len(req.TargetPaths) > 0 {
		entries := make([]workclass.DiffEntry, 0, len(req.TargetPaths))
		for _, p := range req.TargetPaths {
			entries = append(entries, workclass.DiffEntry{Operation: workclass.DiffModify, Path: p})
		}
		pathDec := eval.CheckPaths(workclass.PathCheckRequest{
			WorkClassID:                targetID,
			Repo:                       repo,
			Entries:                    entries,
			ArchBoundarySignedApproval: serverSignedApproved,
		})
		if !pathDec.Allowed {
			if pathDec.Reason == workclass.ReasonProtectedPath {
				return s.deferToPendingApproval(ctx, caller, targetWC, req, parentWS, childDepth, corrID, now,
					pathDec.Reason,
					fmt.Sprintf("target_paths touch protected paths requiring %s signed approval; converted to pending human approval item instead of executing", workclass.PresetArchBoundary),
					pathDec.Violations)
			}
			code := ErrCodePathViolation
			if pathDec.Reason == workclass.ReasonRepoOutOfScope {
				code = ErrCodeRepoOutOfScope
			}
			return SpawnWorkstreamResponse{}, &TypedError{
				Code:         code,
				HTTPStatus:   http.StatusForbidden,
				Message:      pathDec.Message,
				WorkClassID:  targetID,
				DenialReason: pathDec.Reason,
				Escalation:   pathDec.Escalation,
				Violations:   pathDec.Violations,
			}
		}
	}

	// 4. Enforce optional caller-to-target allowlist, workflow_name binding,
	//    and PolicyEvaluator.CheckTrigger.
	wfName := strings.TrimSpace(req.WorkflowName)
	if wfName == "" {
		wfName = string(targetWC.DeliverableAdapter)
	} else if wfName != string(targetWC.DeliverableAdapter) && wfName != targetWC.ID {
		return SpawnWorkstreamResponse{}, &TypedError{
			Code:        ErrCodePrivilegeEscalation,
			HTTPStatus:  http.StatusForbidden,
			Message:     fmt.Sprintf("workflow_name %q is not bound to target workclass %q (allowed: %q or %q)", wfName, targetID, targetWC.DeliverableAdapter, targetWC.ID),
			WorkClassID: targetID,
		}
	}

	if allowTargets, hasCustom := s.callerTargetAllowlist[callerWCID]; hasCustom && !slices.Contains(allowTargets, targetID) {
		return SpawnWorkstreamResponse{}, &TypedError{
			Code:         ErrCodeTriggerNotAllowed,
			HTTPStatus:   http.StatusForbidden,
			Message:      fmt.Sprintf("caller workclass %q is not allowed to spawn target workclass %q", callerWCID, targetID),
			WorkClassID:  targetID,
			DenialReason: workclass.ReasonTriggerNotAllowed,
			Escalation:   targetWC.Escalation.OnPolicyDenial,
		}
	}

	effectiveTrigger := workclass.TriggerSpawned
	if targetID == workclass.PresetArchBoundary && serverSignedApproved {
		effectiveTrigger = workclass.TriggerHumanSigned
	}

	trigDec := eval.CheckTrigger(workclass.TriggerRequest{
		WorkClassID: targetID,
		Trigger:     effectiveTrigger,
		Repo:        repo,
	})
	if !trigDec.Allowed {
		code := ErrCodeTriggerNotAllowed
		if trigDec.Reason == workclass.ReasonRepoOutOfScope {
			code = ErrCodeRepoOutOfScope
		}
		return SpawnWorkstreamResponse{}, &TypedError{
			Code:         code,
			HTTPStatus:   http.StatusForbidden,
			Message:      trigDec.Message,
			WorkClassID:  targetID,
			DenialReason: trigDec.Reason,
			Escalation:   trigDec.Escalation,
		}
	}

	// 5. Enforce caller workclass max_spawn_depth before checking target caps.
	if childDepth > callerWC.Budget.MaxSpawnDepth {
		return SpawnWorkstreamResponse{}, &TypedError{
			Code:         ErrCodeSpawnDepthExceeded,
			HTTPStatus:   http.StatusForbidden,
			Message:      fmt.Sprintf("child spawn_depth %d exceeds caller workclass %q max_spawn_depth %d", childDepth, callerWCID, callerWC.Budget.MaxSpawnDepth),
			WorkClassID:  targetID,
			DenialReason: workclass.ReasonSpawnDepthExceeded,
			Escalation:   callerWC.Escalation.OnPolicyDenial,
			Details: map[string]any{
				"parent_spawn_depth": caller.SpawnDepth,
				"child_spawn_depth":  childDepth,
				"max_spawn_depth":    callerWC.Budget.MaxSpawnDepth,
				"caller_workclass":   callerWCID,
			},
		}
	}

	// 6. Query remaining cp-egress budget fail-closed.
	var spentUSD float64
	if s.budget != nil {
		snap, err := s.budget.WorkstreamBudget(ctx, parentWS, caller.Job)
		if err != nil {
			return SpawnWorkstreamResponse{}, newTypedError(http.StatusServiceUnavailable, ErrCodeStateUnavailable, "cp-egress budget check unavailable; refusing spawn fail-closed")
		}
		if math.IsNaN(snap.SpentUSD) || math.IsInf(snap.SpentUSD, 0) || snap.SpentUSD < 0 {
			return SpawnWorkstreamResponse{}, newTypedError(http.StatusServiceUnavailable, ErrCodeStateUnavailable, "invalid cp-egress budget snapshot")
		}
		spentUSD = snap.SpentUSD
		if snap.Blocked {
			return SpawnWorkstreamResponse{}, &TypedError{
				Code:         ErrCodeBudgetExceeded,
				HTTPStatus:   http.StatusTooManyRequests,
				Message:      fmt.Sprintf("cp-egress budget is blocked for workstream %q (reason=%s)", parentWS, snap.StopReason),
				WorkClassID:  targetID,
				DenialReason: workclass.ReasonBudgetExceeded,
				Escalation:   targetWC.Escalation.OnBudgetExceed,
				Details: map[string]any{
					"stop_reason": snap.StopReason,
					"spent_usd":   snap.SpentUSD,
					"limit_usd":   snap.LimitUSD,
				},
			}
		}
		if snap.LimitTokens > 0 && snap.TotalTokens >= snap.LimitTokens {
			return SpawnWorkstreamResponse{}, &TypedError{
				Code:         ErrCodeBudgetExceeded,
				HTTPStatus:   http.StatusTooManyRequests,
				Message:      fmt.Sprintf("cp-egress token budget exhausted (%d / %d tokens)", snap.TotalTokens, snap.LimitTokens),
				WorkClassID:  targetID,
				DenialReason: workclass.ReasonBudgetExceeded,
				Escalation:   targetWC.Escalation.OnBudgetExceed,
				Details: map[string]any{
					"total_tokens": snap.TotalTokens,
					"limit_tokens": snap.LimitTokens,
				},
			}
		}
		if snap.LimitUSD > 0 {
			remaining := snap.LimitUSD - snap.SpentUSD
			if remaining <= 1e-12 || (req.EstimatedUSD > 0 && req.EstimatedUSD > remaining+1e-12) {
				if remaining < 0 {
					remaining = 0
				}
				return SpawnWorkstreamResponse{}, &TypedError{
					Code:         ErrCodeBudgetExceeded,
					HTTPStatus:   http.StatusTooManyRequests,
					Message:      fmt.Sprintf("cp-egress remaining budget $%.4f is insufficient for spawn (spent $%.4f / limit $%.4f, estimated $%.4f)", remaining, snap.SpentUSD, snap.LimitUSD, req.EstimatedUSD),
					WorkClassID:  targetID,
					DenialReason: workclass.ReasonBudgetExceeded,
					Escalation:   targetWC.Escalation.OnBudgetExceed,
					Details: map[string]any{
						"spent_usd":     snap.SpentUSD,
						"limit_usd":     snap.LimitUSD,
						"remaining_usd": remaining,
						"estimated_usd": req.EstimatedUSD,
					},
				}
			}
		}
		if snap.SpentUSD >= callerWC.Budget.MaxUSD-1e-12 {
			return SpawnWorkstreamResponse{}, &TypedError{
				Code:         ErrCodeBudgetExceeded,
				HTTPStatus:   http.StatusTooManyRequests,
				Message:      fmt.Sprintf("parent workstream spend $%.4f reached caller workclass %q max_usd $%.4f", snap.SpentUSD, callerWCID, callerWC.Budget.MaxUSD),
				WorkClassID:  targetID,
				DenialReason: workclass.ReasonBudgetExceeded,
				Escalation:   callerWC.Escalation.OnBudgetExceed,
			}
		}
	}

	// 7. Atomically evaluate runtime metrics + PolicyEvaluator.CheckSpawn and
	//    reserve an in-flight concurrency slot for (tenantID, targetID).
	inFlightKey := runtimeTenantKey{tenantID: tenantID, key: targetID}
	s.mu.Lock()
	var metrics WorkClassMetrics
	if s.runtimeState != nil {
		var err error
		metrics, err = s.runtimeState.WorkClassMetrics(ctx, targetID, repo)
		if err != nil {
			s.mu.Unlock()
			return SpawnWorkstreamResponse{}, newTypedError(http.StatusServiceUnavailable, ErrCodeStateUnavailable, "runtime state lookup unavailable; refusing spawn fail-closed")
		}
	}
	effectiveActive := metrics.ActiveRuns + s.inFlightSpawns[inFlightKey]
	spawnDec := eval.CheckSpawn(workclass.SpawnRequest{
		WorkClassID:  targetID,
		ActiveRuns:   effectiveActive,
		OpenPRs:      metrics.OpenPRs,
		SpawnDepth:   childDepth,
		SpentUSD:     spentUSD,
		EstimatedUSD: req.EstimatedUSD,
		Repo:         repo,
	})
	if !spawnDec.Allowed {
		s.mu.Unlock()
		return SpawnWorkstreamResponse{}, typedErrorFromSpawnDecision(spawnDec, childDepth, effectiveActive, metrics.OpenPRs, spentUSD, req.EstimatedUSD)
	}
	s.inFlightSpawns[inFlightKey]++
	s.mu.Unlock()

	committed := false
	defer func() {
		if !committed {
			s.mu.Lock()
			if s.inFlightSpawns[inFlightKey] > 1 {
				s.inFlightSpawns[inFlightKey]--
			} else {
				delete(s.inFlightSpawns, inFlightKey)
			}
			s.mu.Unlock()
		}
	}()

	// 8. Stamp authoritative child workstream.id, parent lineage, depth, and
	//    correlation metadata (overwriting any colliding caller metadata keys).
	childWSID := buildChildWorkstreamID(targetID, req.GoalID, req.PlanFingerprint)

	corr := CorrelationMeta{
		TenantID:           tenantID,
		CorrelationID:      corrID,
		Source:             "spawn_workstream",
		Fingerprint:        firstNonEmpty(req.PlanFingerprint, childWSID),
		DeployEnv:          s.deployEnv,
		WorkstreamID:       childWSID,
		ParentWorkstreamID: parentWS,
		SpawnDepth:         childDepth,
		CallerWorkClass:    callerWCID,
		CallerWorker:       caller.Worker,
		CallerJob:          caller.Job,
		CallerAttempt:      caller.Attempt,
		Repo:               repo,
		GoalID:             strings.TrimSpace(req.GoalID),
		ChangeID:           strings.TrimSpace(req.ChangeID),
		PlanFingerprint:    strings.TrimSpace(req.PlanFingerprint),
	}

	stampedMeta := make(map[string]string, len(req.Metadata)+14)
	maps.Copy(stampedMeta, req.Metadata)
	// Control-plane stamped lineage keys always win over caller-supplied metadata.
	stampedMeta["tenant_id"] = tenantID
	stampedMeta["workstream.tenant_id"] = tenantID
	stampedMeta["workstream.id"] = childWSID
	stampedMeta["workstream.parent_id"] = parentWS
	stampedMeta["parent_workstream_id"] = parentWS
	stampedMeta["workstream.spawn_depth"] = strconv.Itoa(childDepth)
	stampedMeta["spawn_depth"] = strconv.Itoa(childDepth)
	stampedMeta["workstream.workclass"] = targetID
	stampedMeta["workclass_id"] = targetID
	stampedMeta["workstream.caller_workclass"] = callerWCID
	stampedMeta["caller_workclass"] = callerWCID
	stampedMeta["workstream.caller_worker"] = caller.Worker
	stampedMeta["workstream.caller_job"] = caller.Job
	stampedMeta["workstream.trigger"] = string(effectiveTrigger)
	stampedMeta["correlation_id"] = corrID
	if s.deployEnv != "" {
		stampedMeta["deploy_env"] = s.deployEnv
	}

	submission := ChildWorkstreamSubmission{
		TenantID:           tenantID,
		WorkstreamID:       childWSID,
		ParentWorkstreamID: parentWS,
		SpawnDepth:         childDepth,
		WorkClassID:        targetID,
		DeliverableAdapter: string(targetWC.DeliverableAdapter),
		WorkflowName:       wfName,
		Trigger:            effectiveTrigger,
		Title:              title,
		Description:        strings.TrimSpace(req.Description),
		Repo:               repo,
		GoalID:             strings.TrimSpace(req.GoalID),
		ChangeID:           strings.TrimSpace(req.ChangeID),
		SliceKey:           strings.TrimSpace(req.SliceKey),
		PlanFingerprint:    strings.TrimSpace(req.PlanFingerprint),
		TargetPaths:        slices.Clone(req.TargetPaths),
		EstimatedUSD:       req.EstimatedUSD,
		Correlation:        corr,
		Metadata:           stampedMeta,
		Input:              cloneShallowMap(req.Input),
		SubmittedAt:        now,
	}

	receipt, err := s.submitter.SubmitWorkstream(ctx, submission)
	if err != nil {
		s.log.Warn("spawn_workstream hatchet submit failed",
			slog.String("caller_workclass", callerWCID),
			slog.String("parent_workstream_id", parentWS),
			slog.String("target_workclass", targetID),
			slog.String("error", s.redactor.scrub(err.Error())))
		return SpawnWorkstreamResponse{}, newTypedError(http.StatusBadGateway, ErrCodeSubmitFailed, s.redactor.scrub("failed to submit child workstream to Hatchet: "+err.Error()))
	}

	// Atomically promote in-flight reservation into recorded active run.
	s.mu.Lock()
	if trec, ok := s.runtimeState.(TenantSpawnRecorder); ok {
		trec.RecordSpawnForTenant(tenantID, childWSID, targetID)
	} else if rec, ok := s.runtimeState.(SpawnRecorder); ok {
		rec.RecordSpawn(childWSID, targetID)
	}
	if s.inFlightSpawns[inFlightKey] > 1 {
		s.inFlightSpawns[inFlightKey]--
	} else {
		delete(s.inFlightSpawns, inFlightKey)
	}
	committed = true
	s.mu.Unlock()

	s.log.Info("spawn_workstream submitted",
		slog.String("tenant_id", tenantID),
		slog.String("caller_workclass", callerWCID),
		slog.String("parent_workstream_id", parentWS),
		slog.String("child_workstream_id", childWSID),
		slog.String("target_workclass", targetID),
		slog.Int("spawn_depth", childDepth),
		slog.String("workflow_run_id", receipt.WorkflowRunID))

	resp := SpawnWorkstreamResponse{
		TenantID:           tenantID,
		Status:             "spawned",
		WorkstreamID:       childWSID,
		ParentWorkstreamID: parentWS,
		SpawnDepth:         childDepth,
		WorkClassID:        targetID,
		DeliverableAdapter: string(targetWC.DeliverableAdapter),
		WorkflowName:       firstNonEmpty(receipt.WorkflowName, wfName),
		WorkflowRunID:      receipt.WorkflowRunID,
		EventID:            receipt.EventID,
		Correlation:        corr,
		Metadata:           stampedMeta,
	}
	if s.onWorkstreamSpawned != nil {
		s.onWorkstreamSpawned(ctx, resp, req)
	}
	return resp, nil
}

func (s *Spawner) deferToPendingApproval(
	ctx context.Context,
	caller CallerIdentity,
	targetWC workclass.WorkClass,
	req SpawnWorkstreamRequest,
	parentWS string,
	childDepth int,
	corrID string,
	now time.Time,
	reason workclass.DenialReason,
	msg string,
	violations []workclass.PathViolation,
) (SpawnWorkstreamResponse, *TypedError) {
	item := PendingApproval{
		ID:                 "apr-" + randomID(),
		TenantID:           caller.TenantID,
		Status:             ApprovalStatusPending,
		RequestedWorkClass: targetWC.ID,
		CallerWorkClass:    caller.WorkClass,
		CallerWorker:       caller.Worker,
		CallerJob:          caller.Job,
		ParentWorkstreamID: parentWS,
		ChildSpawnDepth:    childDepth,
		Repo:               strings.TrimSpace(req.Repo),
		Title:              strings.TrimSpace(req.Title),
		Description:        strings.TrimSpace(req.Description),
		TargetPaths:        slices.Clone(req.TargetPaths),
		Reason:             reason,
		Message:            msg,
		Violations:         slices.Clone(violations),
		Correlation: CorrelationMeta{
			TenantID:           caller.TenantID,
			CorrelationID:      corrID,
			Source:             "spawn_workstream",
			DeployEnv:          s.deployEnv,
			ParentWorkstreamID: parentWS,
			SpawnDepth:         childDepth,
			CallerWorkClass:    caller.WorkClass,
			CallerWorker:       caller.Worker,
			CallerJob:          caller.Job,
			CallerAttempt:      caller.Attempt,
			Repo:               strings.TrimSpace(req.Repo),
			GoalID:             strings.TrimSpace(req.GoalID),
			ChangeID:           strings.TrimSpace(req.ChangeID),
			PlanFingerprint:    strings.TrimSpace(req.PlanFingerprint),
		},
		CreatedAt: now,
	}

	saved, err := s.approvals.Create(ctx, item)
	if err != nil {
		return SpawnWorkstreamResponse{}, newTypedError(http.StatusServiceUnavailable, ErrCodeStateUnavailable, "failed to record pending human approval item; refusing execution fail-closed")
	}

	s.log.Warn("spawn_workstream converted arch-boundary request to pending approval",
		slog.String("approval_id", saved.ID),
		slog.String("caller_workclass", caller.WorkClass),
		slog.String("parent_workstream_id", parentWS),
		slog.String("requested_workclass", targetWC.ID),
		slog.String("reason", string(reason)))

	return SpawnWorkstreamResponse{}, &TypedError{
		Code:              ErrCodeArchBoundaryApproval,
		HTTPStatus:        http.StatusForbidden,
		Message:           msg,
		WorkClassID:       targetWC.ID,
		DenialReason:      reason,
		Escalation:        targetWC.Escalation.OnPolicyDenial,
		Violations:        violations,
		PendingApprovalID: saved.ID,
		PendingApproval:   &saved,
		Details: map[string]any{
			"executed":        false,
			"approval_status": saved.Status,
		},
	}
}

func typedErrorFromSpawnDecision(dec workclass.Decision, depth, activeRuns, openPRs int, spentUSD, estimatedUSD float64) *TypedError {
	status := http.StatusForbidden
	code := ErrCodeInvalidRequest
	switch dec.Reason {
	case workclass.ReasonSpawnDepthExceeded:
		code = ErrCodeSpawnDepthExceeded
		status = http.StatusForbidden
	case workclass.ReasonConcurrencyExceeded:
		code = ErrCodeConcurrencyExceeded
		status = http.StatusTooManyRequests
	case workclass.ReasonOpenPRsExceeded:
		code = ErrCodeOpenPRsExceeded
		status = http.StatusTooManyRequests
	case workclass.ReasonBudgetExceeded:
		code = ErrCodeBudgetExceeded
		status = http.StatusTooManyRequests
	case workclass.ReasonRepoOutOfScope:
		code = ErrCodeRepoOutOfScope
		status = http.StatusForbidden
	case workclass.ReasonUnknownWorkClass:
		code = ErrCodeUnknownWorkClass
		status = http.StatusForbidden
	default:
		// All other denial reasons map to ErrCodeInvalidRequest / 403.
	}
	return &TypedError{
		Code:         code,
		HTTPStatus:   status,
		Message:      dec.Message,
		WorkClassID:  dec.WorkClassID,
		DenialReason: dec.Reason,
		Escalation:   dec.Escalation,
		Details: map[string]any{
			"spawn_depth":   depth,
			"active_runs":   activeRuns,
			"open_prs":      openPRs,
			"spent_usd":     spentUSD,
			"estimated_usd": estimatedUSD,
		},
	}
}

func buildChildWorkstreamID(workClassID, goalID, planFingerprint string) string {
	cleanSlug := func(s string) string {
		s = strings.ToLower(strings.TrimSpace(s))
		var b strings.Builder
		for _, r := range s {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
				b.WriteRune(r)
			}
		}
		out := b.String()
		if len(out) > 24 {
			return out[:24]
		}
		return out
	}
	parts := []string{"ws", cleanSlug(workClassID)}
	if g := cleanSlug(goalID); g != "" {
		parts = append(parts, g)
	}
	if fp := cleanSlug(planFingerprint); fp != "" {
		parts = append(parts, fp)
	}
	parts = append(parts, randomID()[:8])
	return strings.Join(parts, "-")
}
