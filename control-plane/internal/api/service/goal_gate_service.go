package service

import (
	"context"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// GoalGateService is the transport-agnostic, DI-injectable core domain service
// governing tenant-scoped Goals, HITL Gate decisions (including dual
// ao_gate_audit + approval_audit persistence), and workstream lookups for
// operator control endpoints.
type GoalGateService struct {
	store store.TenantTxRunner
}

// NewGoalGateService constructs a GoalGateService backed by st.
func NewGoalGateService(st store.TenantTxRunner) *GoalGateService {
	return &GoalGateService{store: st}
}

func (s *GoalGateService) checkStore() error {
	if s == nil || s.store == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "execution store is not configured")
	}
	return nil
}

// CreateGoalInput describes a Goal creation request.
type CreateGoalInput struct {
	ID          string
	Title       string
	Description string
	Priority    *int
	Project     string
	Tags        []string
}

// GateDecisionInput describes an approver's decision on a HITL gate or direct
// HITL approval record.
type GateDecisionInput struct {
	GateID                string
	Decision              domain.ApprovalDecision
	Reason                string
	Comment               string
	RequireMFA            bool
	RequireReasonOnReject bool
}

// GateDecisionResult captures either a standard attention-item gate resolution
// or a direct HITL approval fallback resolution.
type GateDecisionResult struct {
	Resolution   store.GateResolution
	DirectHITL   bool
	HITLApproval domain.HITLApproval
	HITLRecord   domain.ApprovalRecord
}

// ListGoals returns tenant-scoped Goals matching filter.
func (s *GoalGateService) ListGoals(ctx context.Context, tid domain.TenantID, filter store.GoalFilter) ([]domain.Goal, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var goals []domain.Goal
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		goals, err = repos.Execution.ListGoals(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return goals, nil
}

// GetGoal returns a single tenant-scoped Goal by ID.
func (s *GoalGateService) GetGoal(ctx context.Context, tid domain.TenantID, id string) (domain.Goal, error) {
	if err := s.checkStore(); err != nil {
		return domain.Goal{}, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.Goal{}, domain.NewError(domain.ErrCodeValidation, "goal id is required")
	}
	var goal domain.Goal
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		goal, err = repos.Execution.GetGoal(ctx, id)
		return err
	}); err != nil {
		return domain.Goal{}, err
	}
	return goal, nil
}

// CreateGoal creates a new tenant-scoped Goal attributed to principal.
func (s *GoalGateService) CreateGoal(ctx context.Context, tid domain.TenantID, principal domain.Principal, in CreateGoalInput) (domain.Goal, error) {
	if err := s.checkStore(); err != nil {
		return domain.Goal{}, err
	}
	cleanTID, err := requirePrincipalInTenant(tid, principal)
	if err != nil {
		return domain.Goal{}, err
	}
	priority := 50
	if in.Priority != nil {
		priority = *in.Priority
	}
	actor := firstNonEmptyString(principal.DisplayName(), principal.Email, principal.Key())
	var goal domain.Goal
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		goal, err = repos.Execution.CreateGoal(ctx, domain.Goal{
			ID:          strings.TrimSpace(in.ID),
			Title:       in.Title,
			Description: in.Description,
			Priority:    priority,
			Project:     in.Project,
			Tags:        in.Tags,
			CreatedBy:   actor,
		})
		return err
	}); err != nil {
		return domain.Goal{}, err
	}
	return goal, nil
}

// UpdateGoalStatus transitions a tenant-scoped Goal to target status with reason.
func (s *GoalGateService) UpdateGoalStatus(ctx context.Context, tid domain.TenantID, id string, target domain.GoalStatus, reason string) (domain.Goal, error) {
	if err := s.checkStore(); err != nil {
		return domain.Goal{}, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.Goal{}, domain.NewError(domain.ErrCodeValidation, "goal id is required")
	}
	var goal domain.Goal
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		goal, err = repos.Execution.UpdateGoalStatus(ctx, id, target, reason)
		return err
	}); err != nil {
		return domain.Goal{}, err
	}
	return goal, nil
}

// ReprioritizeGoal updates a tenant-scoped Goal's priority and records reason.
func (s *GoalGateService) ReprioritizeGoal(ctx context.Context, tid domain.TenantID, id string, priority int, reason string) (domain.Goal, error) {
	if err := s.checkStore(); err != nil {
		return domain.Goal{}, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.Goal{}, domain.NewError(domain.ErrCodeValidation, "goal id is required")
	}
	var goal domain.Goal
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		goal, err = repos.Execution.ReprioritizeGoal(ctx, id, priority, reason)
		return err
	}); err != nil {
		return domain.Goal{}, err
	}
	return goal, nil
}

// DecideGate resolves a pending gate (or direct HITL approval when no gate
// attention item exists) atomically with RBAC/MFA validation and immutable
// dual audit logging.
func (s *GoalGateService) DecideGate(ctx context.Context, tid domain.TenantID, principal domain.Principal, in GateDecisionInput) (GateDecisionResult, error) {
	if err := s.checkStore(); err != nil {
		return GateDecisionResult{}, err
	}
	cleanTID, err := requirePrincipalInTenant(tid, principal)
	if err != nil {
		return GateDecisionResult{}, err
	}
	gateID := strings.TrimSpace(in.GateID)
	if gateID == "" {
		return GateDecisionResult{}, domain.NewError(domain.ErrCodeValidation, "gate id is required")
	}
	action := domain.ApprovalDecision(strings.ToLower(strings.TrimSpace(string(in.Decision))))
	if action != domain.DecisionApprove && action != domain.DecisionReject {
		return GateDecisionResult{}, domain.NewError(domain.ErrCodeValidation, "decision must be 'approve' or 'reject'")
	}
	policy := store.ApprovalPolicy{
		RequireMFA:            in.RequireMFA,
		RequireReasonOnReject: in.RequireReasonOnReject,
	}
	var out GateDecisionResult
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var txErr error
		out.Resolution, txErr = repos.Approvals.ResolveGate(ctx, gateID, principal, action, in.Reason, in.Comment, policy)
		if txErr == nil {
			return nil
		}
		if domain.IsCode(txErr, domain.ErrCodeNotFound) {
			hItem, rec, hitlErr := repos.Approvals.ResolveHITLApproval(ctx, gateID, principal, action, in.Reason, policy)
			if hitlErr == nil {
				out.DirectHITL = true
				out.HITLApproval = hItem
				out.HITLRecord = rec
				return nil
			}
			if !domain.IsCode(hitlErr, domain.ErrCodeNotFound) {
				return hitlErr
			}
		}
		return txErr
	}); err != nil {
		return GateDecisionResult{}, err
	}
	return out, nil
}

// AdvanceWorkstreamOnGateResolved performs post-approval workstream progression
// atomically inside a single tenant-scoped transaction:
//  1. When a deferred HITLApproval was settled as approved, it creates/resumes
//     the deferred child workstream and queues its initial execution attempt.
//  2. When the resolved gate is attached to a workstream executing a
//     WorkstreamFlow, it advances current_stage to the next flow step (or marks
//     the workstream completed after the final stage) and queues the next
//     execution attempt while running.
//
// Non-approved decisions are a no-op after fail-closed tenant validation.
func (s *GoalGateService) AdvanceWorkstreamOnGateResolved(
	ctx context.Context,
	tid domain.TenantID,
	res store.GateResolution,
) error {
	if err := s.checkStore(); err != nil {
		return err
	}
	cleanTID := tid.Normalized()
	if err := cleanTID.Validate(); err != nil {
		return err
	}
	if res.Decision != domain.DecisionApprove {
		return nil
	}
	hasHITL := res.HITLSettled && strings.TrimSpace(res.GateID) != ""
	wsID := res.Item.WorkstreamID.Normalized().String()
	if !hasHITL && wsID == "" {
		return nil
	}
	now := time.Now().UTC()

	return s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		if hasHITL {
			if err := resumeApprovedHITLWorkstream(ctx, repos, res, now); err != nil {
				return err
			}
		}
		if wsID != "" {
			if err := advanceWorkstreamFlowStage(ctx, repos, wsID, res, now); err != nil {
				return err
			}
		}
		return nil
	})
}

func resumeApprovedHITLWorkstream(
	ctx context.Context,
	repos store.Repos,
	res store.GateResolution,
	now time.Time,
) error {
	hitl, err := repos.Approvals.GetHITLApproval(ctx, strings.TrimSpace(res.GateID))
	if err != nil {
		return err
	}
	childWSID := domain.WorkstreamID("ws-resumed-" + hitl.ID)
	kind := firstNonEmptyString(hitl.RequestedWorkClass, "engineering")
	meta := map[string]any{
		"resumed_from_hitl_id": hitl.ID,
		"workclass_id":         hitl.RequestedWorkClass,
		"caller_workclass":     hitl.CallerWorkClass,
		"title":                hitl.Title,
		"target_paths":         hitl.TargetPaths,
		"approved_by":          res.Approval.Principal,
		"approval_audit_id":    res.ApprovalAuditID,
		"gate_audit_id":        res.GateAuditID,
	}
	if _, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
		ID:                 childWSID,
		Kind:               kind,
		Status:             domain.WorkstreamStatusQueued,
		Repository:         hitl.Repository,
		ParentWorkstreamID: hitl.ParentWorkstreamID,
		CurrentStage:       "execute",
		Metadata:           meta,
	}); err != nil {
		return err
	}
	_, err = repos.Execution.CreateExecutionAttempt(ctx, domain.ExecutionAttempt{
		WorkstreamID:  childWSID,
		AttemptNumber: 1,
		WorkClass:     hitl.RequestedWorkClass,
		Status:        domain.ExecutionAttemptQueued,
		StartedAt:     now,
		Metadata: map[string]any{
			"resumed_from_hitl_id": hitl.ID,
			"approved_by":          res.Approval.Principal,
		},
	})
	return err
}

func advanceWorkstreamFlowStage(
	ctx context.Context,
	repos store.Repos,
	wsID string,
	res store.GateResolution,
	now time.Time,
) error {
	ws, err := repos.Execution.GetWorkstream(ctx, wsID)
	if err != nil {
		if domain.IsCode(err, domain.ErrCodeNotFound) {
			return nil
		}
		return err
	}
	if ws.FlowID.IsEmpty() {
		return nil
	}
	flow, err := repos.Catalog.GetFlow(ctx, ws.FlowID.String())
	if err != nil {
		if domain.IsCode(err, domain.ErrCodeNotFound) {
			return nil
		}
		return err
	}
	nextStage := ""
	nextStatus := domain.WorkstreamStatusRunning
	nextWC := flow.WorkClass
	if len(flow.Steps) > 0 {
		curIdx := -1
		for i, step := range flow.Steps {
			if step.ID == ws.CurrentStage || step.Name == ws.CurrentStage {
				curIdx = i
				break
			}
		}
		if curIdx+1 < len(flow.Steps) {
			step := flow.Steps[curIdx+1]
			nextStage = step.ID
			if step.WorkClass != "" {
				nextWC = step.WorkClass
			}
		} else {
			nextStage = ws.CurrentStage
			nextStatus = domain.WorkstreamStatusCompleted
		}
	}
	ws.CurrentStage = nextStage
	ws.Status = nextStatus
	if ws.Metadata == nil {
		ws.Metadata = map[string]any{}
	}
	ws.Metadata["last_gate_approved_id"] = res.GateID
	ws.Metadata["last_gate_approved_by"] = res.Approval.Principal
	if nextStatus == domain.WorkstreamStatusCompleted {
		ws.CompletedAt = &now
	}
	if _, err := repos.Execution.UpsertWorkstream(ctx, ws); err != nil {
		return err
	}
	if nextStatus == domain.WorkstreamStatusRunning {
		existing, err := repos.Execution.ListExecutionAttempts(ctx, store.ExecutionAttemptFilter{WorkstreamID: ws.ID.String()})
		if err != nil {
			return err
		}
		_, err = repos.Execution.CreateExecutionAttempt(ctx, domain.ExecutionAttempt{
			WorkstreamID:  ws.ID,
			StoryID:       ws.StoryID,
			AttemptNumber: len(existing) + 1,
			WorkClass:     nextWC,
			Status:        domain.ExecutionAttemptQueued,
			StartedAt:     now,
			Metadata: map[string]any{
				"flow_id":       ws.FlowID.String(),
				"current_stage": nextStage,
				"gate_id":       res.GateID,
			},
		})
		return err
	}
	return nil
}

// GetWorkstream fetches a tenant-scoped Workstream by ID.
func (s *GoalGateService) GetWorkstream(ctx context.Context, tid domain.TenantID, wsID string) (domain.Workstream, error) {
	if err := s.checkStore(); err != nil {
		return domain.Workstream{}, err
	}
	wsID = strings.TrimSpace(wsID)
	if wsID == "" {
		return domain.Workstream{}, domain.NewError(domain.ErrCodeValidation, "workstream id is required")
	}
	var ws domain.Workstream
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		ws, err = repos.Execution.GetWorkstream(ctx, wsID)
		return err
	}); err != nil {
		return domain.Workstream{}, err
	}
	return ws, nil
}

func firstNonEmptyString(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
