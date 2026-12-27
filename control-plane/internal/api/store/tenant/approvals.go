package tenant

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// ApprovalAuditFilter filters ListApprovalAudit results.
type ApprovalAuditFilter struct {
	StoryID   string
	GateID    string
	Principal string
	Limit     int
}

// HITLApprovalFilter filters ListHITLApprovals results.
type HITLApprovalFilter struct {
	Status             domain.HITLApprovalStatus
	ParentWorkstreamID string
	Limit              int
}

// ApprovalPolicy controls MFA step-up and rejection reason enforcement on
// runtime gate and HITL approval decisions.
type ApprovalPolicy struct {
	RequireMFA            bool
	RequireReasonOnReject bool
}

// GateResolution summarizes a resolved attention gate and its dual audit rows.
type GateResolution struct {
	GateAuditID     int64
	ApprovalAuditID int64
	GateID          string
	ItemID          string
	Decision        domain.ApprovalDecision
	Item            domain.AttentionItem
	Approval        domain.ApprovalRecord
	HITLSettled     bool
}

// ApprovalRepo is the tenant-scoped repository for append-only approval_audit
// and ao_gate_audit rows as well as durable hitl_approvals.
type ApprovalRepo struct {
	repoBase
}

// RecordApproval enforces fail-closed approver RBAC authorization, validates
// the story status transition, updates stories.status (and approved_digest /
// needs_reapproval on approve), and appends an immutable row to approval_audit
// on the caller's injected DBTX transaction.
func (r *ApprovalRepo) RecordApproval(ctx context.Context, principal domain.Principal, req domain.DecisionRequest) (domain.Story, domain.ApprovalRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}
	if err := domain.ValidateDecision(principal, req); err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}
	storyID := req.StoryID.Normalized().String()
	if storyID == "" {
		return domain.Story{}, domain.ApprovalRecord{}, domain.NewError(domain.ErrCodeValidation, "story_id is required for story approval")
	}

	story, err := getStoryByID(ctx, r.repoBase, tid, storyID)
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}

	fullReq := req
	fullReq.StoryID = story.ID
	fullReq.CurrentStatus = story.Status
	if strings.TrimSpace(fullReq.StoryDigest) == "" {
		fullReq.StoryDigest = story.StoryDigest
	}

	now := r.now()
	auditRec, err := domain.NewApprovalRecord(principal, fullReq, now)
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}
	targetStatus, err := domain.TargetStoryStatus(auditRec.Decision)
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}

	auditID, err := r.InsertApprovalAudit(ctx, auditRec)
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}
	auditRec.ID = auditID

	approvedDigest := story.ApprovedDigest
	needsReapproval := story.NeedsReapproval
	switch auditRec.Decision {
	case domain.DecisionApprove:
		approvedDigest = auditRec.StoryDigest
		needsReapproval = false
	case domain.DecisionReject, domain.DecisionCancel:
		needsReapproval = false
	}

	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE stories
			SET status = ?, approved_digest = ?, needs_reapproval = ?, updated_at = ?
			WHERE tenant_id = ? AND id = ?
		`),
		string(targetStatus), approvedDigest, boolToInt(needsReapproval), timeToEpoch(now), tid, story.ID,
	); err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, fmt.Errorf("update story %q approval status: %w", story.ID, err)
	}

	updatedStory, err := getStoryByID(ctx, r.repoBase, tid, story.ID.String())
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}
	return updatedStory, auditRec, nil
}

// InsertApprovalAudit appends one immutable approval_audit row scoped to the
// bound tenant and returns its database-assigned ID.
func (r *ApprovalRepo) InsertApprovalAudit(ctx context.Context, rec domain.ApprovalRecord) (int64, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return 0, err
	}
	storyID := rec.StoryID.Normalized().String()
	gateID := strings.TrimSpace(rec.GateID)
	if storyID == "" && gateID == "" {
		return 0, domain.NewError(domain.ErrCodeValidation, "story_id or gate_id is required")
	}
	createdAt := rec.CreatedAt
	if createdAt.IsZero() {
		createdAt = r.now()
	}
	roleStrs := make([]string, 0, len(rec.Roles))
	for _, role := range rec.Roles {
		roleStrs = append(roleStrs, string(role))
	}
	query := r.rebind(`
		INSERT INTO approval_audit
			(tenant_id, story_id, gate_id, principal, principal_key, principal_name, roles_json, auth_method, amr_json, decision, reason, story_digest, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		RETURNING id
	`)
	rolesJSON, err := marshalJSONSlice(roleStrs)
	if err != nil {
		return 0, err
	}
	amrJSON, err := marshalJSONSlice(rec.AMR)
	if err != nil {
		return 0, err
	}
	var id int64
	err = r.dbtx.QueryRowContext(
		ctx,
		query,
		tid,
		storyID,
		gateID,
		rec.Principal,
		rec.PrincipalKey,
		rec.PrincipalName,
		rolesJSON,
		string(rec.AuthMethod),
		amrJSON,
		string(rec.Decision),
		rec.Reason,
		rec.StoryDigest,
		timeToEpoch(createdAt),
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("insert approval_audit: %w", err)
	}
	return id, nil
}

// ListApprovalAudit returns immutable append-only approval audit records
// matching filter within the bound tenant ordered chronologically by id ASC.
func (r *ApprovalRepo) ListApprovalAudit(ctx context.Context, filter ApprovalAuditFilter) ([]domain.ApprovalRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if sid := strings.TrimSpace(filter.StoryID); sid != "" {
		clauses = append(clauses, "story_id = ?")
		args = append(args, sid)
	}
	if gid := strings.TrimSpace(filter.GateID); gid != "" {
		clauses = append(clauses, "gate_id = ?")
		args = append(args, gid)
	}
	if p := strings.TrimSpace(filter.Principal); p != "" {
		clauses = append(clauses, "principal = ?")
		args = append(args, p)
	}
	limit := filter.Limit
	if limit <= 0 || limit > 2000 {
		limit = 500
	}
	query := `
		SELECT id, story_id, gate_id, principal, principal_key, principal_name,
			roles_json, auth_method, amr_json, decision, reason, story_digest, created_at
		FROM approval_audit
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY id ASC LIMIT ?`
	args = append(args, limit)

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list approval_audit: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.ApprovalRecord
	for rows.Next() {
		var rec domain.ApprovalRecord
		var rolesRaw, authMethod, amrRaw, decision string
		var createdEpoch float64
		if scanErr := rows.Scan(
			&rec.ID, &rec.StoryID, &rec.GateID, &rec.Principal, &rec.PrincipalKey, &rec.PrincipalName,
			&rolesRaw, &authMethod, &amrRaw, &decision, &rec.Reason, &rec.StoryDigest, &createdEpoch,
		); scanErr != nil {
			return nil, fmt.Errorf("scan approval_audit: %w", scanErr)
		}
		roles, err := unmarshalJSONRoleSlice(rolesRaw)
		if err != nil {
			return nil, fmt.Errorf("decode approval_audit roles: %w", err)
		}
		amr, err := unmarshalJSONStringSlice(amrRaw)
		if err != nil {
			return nil, fmt.Errorf("decode approval_audit amr: %w", err)
		}
		rec.Roles = roles
		rec.AuthMethod = domain.AuthMethod(authMethod)
		rec.AMR = amr
		rec.Decision = domain.ApprovalDecision(decision)
		rec.CreatedAt = epochToTime(createdEpoch)
		out = append(out, rec)
	}
	return out, rows.Err()
}

// CreateHITLApproval persists a deferred arch-boundary or protected-path HITL
// approval item durably in hitl_approvals scoped to the bound tenant.
func (r *ApprovalRepo) CreateHITLApproval(ctx context.Context, item domain.HITLApproval) (domain.HITLApproval, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.HITLApproval{}, err
	}
	reqWC := strings.TrimSpace(item.RequestedWorkClass)
	if reqWC == "" {
		return domain.HITLApproval{}, domain.NewError(domain.ErrCodeValidation, "requested_workclass is required")
	}
	id := strings.TrimSpace(item.ID)
	if id == "" {
		id = "apr-" + randomHex(8)
	}
	status := item.Status
	if status == "" {
		status = domain.HITLApprovalPending
	}
	if !domain.IsValidHITLApprovalStatus(status) {
		return domain.HITLApproval{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid hitl approval status %q", status))
	}

	now := r.now()
	createdAt := item.CreatedAt
	if createdAt.IsZero() {
		createdAt = now
	}
	nowEpoch := timeToEpoch(now)

	targetPathsJSON, err := marshalJSONSlice(item.TargetPaths)
	if err != nil {
		return domain.HITLApproval{}, err
	}
	violationsJSON, err := marshalJSONSlice(item.Violations)
	if err != nil {
		return domain.HITLApproval{}, err
	}
	corrJSON, err := marshalJSONObj(item.Correlation)
	if err != nil {
		return domain.HITLApproval{}, err
	}

	_, err = r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO hitl_approvals (
				tenant_id, id, status, requested_workclass, caller_workclass, caller_worker, caller_job,
				parent_workstream_id, child_spawn_depth, repository, title, description,
				target_paths_json, denial_reason, message, violations_json, correlation_json,
				resolved_by, resolution, resolution_reason, approval_audit_id,
				created_at, updated_at, resolved_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (tenant_id, id) DO UPDATE SET
				updated_at = excluded.updated_at,
				message = excluded.message
		`),
		tid,
		id,
		string(status),
		reqWC,
		strings.TrimSpace(item.CallerWorkClass),
		strings.TrimSpace(item.CallerWorker),
		strings.TrimSpace(item.CallerJob),
		item.ParentWorkstreamID.Normalized().String(),
		item.ChildSpawnDepth,
		strings.TrimSpace(item.Repository),
		collapseWhitespace(item.Title),
		strings.TrimSpace(item.Description),
		targetPathsJSON,
		strings.TrimSpace(item.DenialReason),
		strings.TrimSpace(item.Message),
		violationsJSON,
		corrJSON,
		strings.TrimSpace(item.ResolvedBy),
		strings.TrimSpace(item.Resolution),
		strings.TrimSpace(item.ResolutionReason),
		item.ApprovalAuditID,
		timeToEpoch(createdAt),
		nowEpoch,
		nullableTimeToEpoch(item.ResolvedAt),
	)
	if err != nil {
		return domain.HITLApproval{}, fmt.Errorf("upsert hitl_approval %q: %w", id, err)
	}
	return r.GetHITLApproval(ctx, id)
}

// GetHITLApproval retrieves a durable HITL approval item by ID within the bound tenant.
func (r *ApprovalRepo) GetHITLApproval(ctx context.Context, id string) (domain.HITLApproval, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.HITLApproval{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, status, requested_workclass, caller_workclass, caller_worker, caller_job,
				parent_workstream_id, child_spawn_depth, repository, title, description,
				target_paths_json, denial_reason, message, violations_json, correlation_json,
				resolved_by, resolution, resolution_reason, approval_audit_id,
				created_at, updated_at, resolved_at
			FROM hitl_approvals WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	item, err := scanHITLApproval(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.HITLApproval{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("hitl approval %q not found", id))
	}
	return item, err
}

// ListHITLApprovals lists tenant-scoped durable HITL approvals ordered by creation time ASC.
func (r *ApprovalRepo) ListHITLApprovals(ctx context.Context, filter HITLApprovalFilter) ([]domain.HITLApproval, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if filter.Status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, string(filter.Status))
	}
	if p := strings.TrimSpace(filter.ParentWorkstreamID); p != "" {
		clauses = append(clauses, "parent_workstream_id = ?")
		args = append(args, p)
	}
	limit := filter.Limit
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	query := `
		SELECT id, status, requested_workclass, caller_workclass, caller_worker, caller_job,
			parent_workstream_id, child_spawn_depth, repository, title, description,
			target_paths_json, denial_reason, message, violations_json, correlation_json,
			resolved_by, resolution, resolution_reason, approval_audit_id,
			created_at, updated_at, resolved_at
		FROM hitl_approvals
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY created_at ASC, id ASC LIMIT ?`
	args = append(args, limit)

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list hitl_approvals: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.HITLApproval
	for rows.Next() {
		item, scanErr := scanHITLApproval(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan hitl_approval: %w", scanErr)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// ResolveHITLApproval enforces fail-closed approver RBAC authorization, appends
// an immutable approval_audit record, and transitions the pending hitl_approval
// to approved or rejected on the caller's injected DBTX transaction.
func (r *ApprovalRepo) ResolveHITLApproval(
	ctx context.Context,
	id string,
	principal domain.Principal,
	decision domain.ApprovalDecision,
	reason string,
	policy ...ApprovalPolicy,
) (domain.HITLApproval, domain.ApprovalRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, err
	}
	if decision != domain.DecisionApprove && decision != domain.DecisionReject {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, domain.NewError(domain.ErrCodeValidation, "hitl approval decision must be 'approve' or 'reject'")
	}
	var pol ApprovalPolicy
	if len(policy) > 0 {
		pol = policy[0]
	}
	now := r.now()
	auditRec, err := domain.NewApprovalRecord(principal, domain.DecisionRequest{
		GateID:                strings.TrimSpace(id),
		Decision:              decision,
		Reason:                reason,
		RequireMFA:            pol.RequireMFA,
		RequireReasonOnReject: pol.RequireReasonOnReject,
	}, now)
	if err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, err
	}

	cur, err := r.GetHITLApproval(ctx, id)
	if err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, err
	}
	if cur.Status != domain.HITLApprovalPending {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("hitl approval %q is already %q", cur.ID, cur.Status))
	}

	auditRec.GateID = cur.ID
	auditID, err := r.InsertApprovalAudit(ctx, auditRec)
	if err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, err
	}
	auditRec.ID = auditID

	nextStatus := domain.HITLApprovalApproved
	if decision == domain.DecisionReject {
		nextStatus = domain.HITLApprovalRejected
	}
	nowEpoch := timeToEpoch(now)
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE hitl_approvals
			SET status = ?, resolved_by = ?, resolution = ?, resolution_reason = ?,
				approval_audit_id = ?, updated_at = ?, resolved_at = ?
			WHERE tenant_id = ? AND id = ?
		`),
		string(nextStatus), auditRec.Principal, string(decision), strings.TrimSpace(reason),
		auditID, nowEpoch, nowEpoch, tid, cur.ID,
	); err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, fmt.Errorf("update hitl_approval %q: %w", cur.ID, err)
	}

	updated, err := r.GetHITLApproval(ctx, cur.ID)
	if err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, err
	}
	return updated, auditRec, nil
}

// ResolveGate enforces fail-closed approver RBAC authorization, records both
// ao_gate_audit and canonical append-only approval_audit rows, resolves the
// pending attention_items row, and atomically settles any paired pending
// hitl_approvals row on the caller's injected DBTX transaction.
func (r *ApprovalRepo) ResolveGate(
	ctx context.Context,
	gateID string,
	principal domain.Principal,
	decision domain.ApprovalDecision,
	reason, comment string,
	policy ...ApprovalPolicy,
) (GateResolution, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return GateResolution{}, err
	}
	if decision != domain.DecisionApprove && decision != domain.DecisionReject {
		return GateResolution{}, domain.NewError(domain.ErrCodeValidation, "gate decision must be 'approve' or 'reject'")
	}
	var pol ApprovalPolicy
	if len(policy) > 0 {
		pol = policy[0]
	}
	now := r.now()
	auditRec, err := domain.NewApprovalRecord(principal, domain.DecisionRequest{
		GateID:                strings.TrimSpace(gateID),
		Decision:              decision,
		Reason:                reason,
		RequireMFA:            pol.RequireMFA,
		RequireReasonOnReject: pol.RequireReasonOnReject,
	}, now)
	if err != nil {
		return GateResolution{}, err
	}

	item, err := getAttentionItemByKey(ctx, r.repoBase, tid, gateID)
	if err != nil {
		return GateResolution{}, err
	}
	if item.DecisionMode == domain.DecisionModeInformational {
		return GateResolution{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("item %q is informational and cannot be resolved as a decision gate", gateID))
	}
	if item.Status != domain.AttentionStatusPending {
		return GateResolution{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("gate %q is already %q", gateID, item.Status))
	}

	nowEpoch := timeToEpoch(now)
	var gateAuditID int64
	if err := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			INSERT INTO ao_gate_audit (tenant_id, gate_id, decision, actor_key, actor_name, reason, comment, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			RETURNING id
		`),
		tid, item.GateID, string(decision), auditRec.PrincipalKey, auditRec.PrincipalName,
		strings.TrimSpace(reason), strings.TrimSpace(comment), nowEpoch,
	).Scan(&gateAuditID); err != nil {
		return GateResolution{}, fmt.Errorf("insert ao_gate_audit: %w", err)
	}

	auditRec.GateID = item.GateID
	approvalAuditID, err := r.InsertApprovalAudit(ctx, auditRec)
	if err != nil {
		return GateResolution{}, err
	}
	auditRec.ID = approvalAuditID

	newStatus := domain.AttentionStatusApproved
	nextHITLStatus := domain.HITLApprovalApproved
	if decision == domain.DecisionReject {
		newStatus = domain.AttentionStatusRejected
		nextHITLStatus = domain.HITLApprovalRejected
	}
	resolvedBy := auditRec.PrincipalName
	if resolvedBy == "" {
		resolvedBy = auditRec.PrincipalKey
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE attention_items
			SET status = ?, updated_at = ?, resolved_at = ?, resolved_by = ?, resolution = ?, resolution_reason = ?
			WHERE tenant_id = ? AND id = ?
		`),
		string(newStatus), nowEpoch, nowEpoch, resolvedBy, string(decision), strings.TrimSpace(reason), tid, item.ID,
	); err != nil {
		return GateResolution{}, fmt.Errorf("update attention_item %q: %w", item.ID, err)
	}

	// Atomically settle any paired pending hitl_approvals row referencing the same gate ID.
	hitlRes, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE hitl_approvals
			SET status = ?, resolved_by = ?, resolution = ?, resolution_reason = ?,
				approval_audit_id = ?, updated_at = ?, resolved_at = ?
			WHERE tenant_id = ? AND id = ? AND status = 'pending'
		`),
		string(nextHITLStatus), auditRec.Principal, string(decision), strings.TrimSpace(reason),
		approvalAuditID, nowEpoch, nowEpoch, tid, item.GateID,
	)
	if err != nil {
		return GateResolution{}, fmt.Errorf("settle paired hitl_approval %q: %w", item.GateID, err)
	}
	hitlAffected, _ := hitlRes.RowsAffected()

	updated, err := getAttentionItemByKey(ctx, r.repoBase, tid, item.ID)
	if err != nil {
		return GateResolution{}, err
	}
	return GateResolution{
		GateAuditID:     gateAuditID,
		ApprovalAuditID: approvalAuditID,
		GateID:          item.GateID,
		ItemID:          item.ID,
		Decision:        decision,
		Item:            updated,
		Approval:        auditRec,
		HITLSettled:     hitlAffected > 0,
	}, nil
}

// ListGateAudits returns all tenant-scoped ao_gate_audit entries for gateID
// ordered by id ASC.
func (r *ApprovalRepo) ListGateAudits(ctx context.Context, gateID string) ([]domain.GateAudit, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	rows, err := r.dbtx.QueryContext(
		ctx,
		r.rebind("SELECT id, gate_id, decision, actor_key, actor_name, reason, comment, created_at FROM ao_gate_audit WHERE tenant_id = ? AND gate_id = ? ORDER BY id ASC"),
		tid, strings.TrimSpace(gateID),
	)
	if err != nil {
		return nil, fmt.Errorf("list ao_gate_audit: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.GateAudit
	for rows.Next() {
		var ga domain.GateAudit
		var dec string
		var createdEpoch float64
		if scanErr := rows.Scan(&ga.ID, &ga.GateID, &dec, &ga.ActorKey, &ga.ActorName, &ga.Reason, &ga.Comment, &createdEpoch); scanErr != nil {
			return nil, fmt.Errorf("scan ao_gate_audit: %w", scanErr)
		}
		ga.Decision = domain.ApprovalDecision(dec)
		ga.CreatedAt = epochToTime(createdEpoch)
		out = append(out, ga)
	}
	return out, rows.Err()
}

func scanHITLApproval(sc scanner) (domain.HITLApproval, error) {
	var item domain.HITLApproval
	var status string
	var pathsRaw, violsRaw, corrRaw string
	var auditID sql.NullInt64
	var createdEpoch, updatedEpoch float64
	var resolvedEpoch sql.NullFloat64
	err := sc.Scan(
		&item.ID, &status, &item.RequestedWorkClass, &item.CallerWorkClass,
		&item.CallerWorker, &item.CallerJob, &item.ParentWorkstreamID, &item.ChildSpawnDepth,
		&item.Repository, &item.Title, &item.Description, &pathsRaw, &item.DenialReason,
		&item.Message, &violsRaw, &corrRaw, &item.ResolvedBy, &item.Resolution,
		&item.ResolutionReason, &auditID, &createdEpoch, &updatedEpoch, &resolvedEpoch,
	)
	if err != nil {
		return domain.HITLApproval{}, err
	}
	targetPaths, err := unmarshalJSONStringSlice(pathsRaw)
	if err != nil {
		return domain.HITLApproval{}, fmt.Errorf("decode hitl_approval target_paths: %w", err)
	}
	violations, err := unmarshalJSONMapSlice(violsRaw)
	if err != nil {
		return domain.HITLApproval{}, fmt.Errorf("decode hitl_approval violations: %w", err)
	}
	corr, err := unmarshalJSONObj(corrRaw)
	if err != nil {
		return domain.HITLApproval{}, fmt.Errorf("decode hitl_approval correlation: %w", err)
	}
	item.Status = domain.HITLApprovalStatus(status)
	item.TargetPaths = targetPaths
	item.Violations = violations
	item.Correlation = corr
	if auditID.Valid {
		v := auditID.Int64
		item.ApprovalAuditID = &v
	}
	item.CreatedAt = epochToTime(createdEpoch)
	item.UpdatedAt = epochToTime(updatedEpoch)
	item.ResolvedAt = nullFloatToTimePtr(resolvedEpoch)
	return item, nil
}
