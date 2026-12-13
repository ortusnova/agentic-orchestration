package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// HITLApprovalFilter filters ListHITLApprovals results.
type HITLApprovalFilter struct {
	Status             domain.HITLApprovalStatus
	ParentWorkstreamID string
	Limit              int
}

// CreateHITLApproval persists a deferred arch-boundary or protected-path HITL
// approval item durably in hitl_approvals (replacing in-memory approval storage).
func (s *Store) CreateHITLApproval(ctx context.Context, item domain.HITLApproval) (domain.HITLApproval, error) {
	if err := s.checkOpen(); err != nil {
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

	now := s.now()
	createdAt := item.CreatedAt
	if createdAt.IsZero() {
		createdAt = now
	}
	nowEpoch := timeToEpoch(now)

	_, err := s.db.ExecContext(
		ctx,
		s.rebind(`
			INSERT INTO hitl_approvals (
				id, status, requested_workclass, caller_workclass, caller_worker, caller_job,
				parent_workstream_id, child_spawn_depth, repository, title, description,
				target_paths_json, denial_reason, message, violations_json, correlation_json,
				resolved_by, resolution, resolution_reason, approval_audit_id,
				created_at, updated_at, resolved_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (id) DO UPDATE SET
				updated_at = excluded.updated_at,
				message = excluded.message
		`),
		id,
		string(status),
		reqWC,
		strings.TrimSpace(item.CallerWorkClass),
		strings.TrimSpace(item.CallerWorker),
		strings.TrimSpace(item.CallerJob),
		strings.TrimSpace(item.ParentWorkstreamID),
		item.ChildSpawnDepth,
		strings.TrimSpace(item.Repository),
		collapseWhitespace(item.Title),
		strings.TrimSpace(item.Description),
		marshalJSONSlice(item.TargetPaths),
		strings.TrimSpace(item.DenialReason),
		strings.TrimSpace(item.Message),
		marshalJSONSlice(item.Violations),
		marshalJSONObj(item.Correlation),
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
	return s.GetHITLApproval(ctx, id)
}

// GetHITLApproval retrieves a durable HITL approval item by ID.
func (s *Store) GetHITLApproval(ctx context.Context, id string) (domain.HITLApproval, error) {
	if err := s.checkOpen(); err != nil {
		return domain.HITLApproval{}, err
	}
	return s.getHITLApprovalTx(ctx, s.db, id)
}

func (s *Store) getHITLApprovalTx(ctx context.Context, q queryable, id string) (domain.HITLApproval, error) {
	row := q.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT id, status, requested_workclass, caller_workclass, caller_worker, caller_job,
				parent_workstream_id, child_spawn_depth, repository, title, description,
				target_paths_json, denial_reason, message, violations_json, correlation_json,
				resolved_by, resolution, resolution_reason, approval_audit_id,
				created_at, updated_at, resolved_at
			FROM hitl_approvals WHERE id = ?
		`),
		strings.TrimSpace(id),
	)
	item, err := scanHITLApproval(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.HITLApproval{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("hitl approval %q not found", id))
	}
	return item, err
}

// ListHITLApprovals lists durable HITL approvals ordered by creation time ASC.
func (s *Store) ListHITLApprovals(ctx context.Context, filter HITLApprovalFilter) ([]domain.HITLApproval, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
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
	`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY created_at ASC, id ASC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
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
// to approved or rejected inside one atomic transaction.
func (s *Store) ResolveHITLApproval(
	ctx context.Context,
	id string,
	principal domain.Principal,
	decision domain.ApprovalDecision,
	reason string,
) (domain.HITLApproval, domain.ApprovalRecord, error) {
	if err := s.checkOpen(); err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, err
	}
	if decision != domain.DecisionApprove && decision != domain.DecisionReject {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, domain.NewError(domain.ErrCodeValidation, "hitl approval decision must be 'approve' or 'reject'")
	}
	now := s.now()
	auditRec, err := domain.NewApprovalRecord(principal, domain.DecisionRequest{
		GateID:   strings.TrimSpace(id),
		Decision: decision,
		Reason:   reason,
	}, now)
	if err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, fmt.Errorf("begin resolve hitl_approval: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := s.getHITLApprovalTx(ctx, tx, id)
	if err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, err
	}
	if cur.Status != domain.HITLApprovalPending {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("hitl approval %q is already %q", cur.ID, cur.Status))
	}

	auditRec.GateID = cur.ID
	auditID, err := s.insertApprovalAuditTx(ctx, tx, auditRec)
	if err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, err
	}
	auditRec.ID = auditID

	nextStatus := domain.HITLApprovalApproved
	if decision == domain.DecisionReject {
		nextStatus = domain.HITLApprovalRejected
	}
	nowEpoch := timeToEpoch(now)
	if _, err := tx.ExecContext(
		ctx,
		s.rebind(`
			UPDATE hitl_approvals
			SET status = ?, resolved_by = ?, resolution = ?, resolution_reason = ?,
				approval_audit_id = ?, updated_at = ?, resolved_at = ?
			WHERE id = ?
		`),
		string(nextStatus), auditRec.Principal, string(decision), strings.TrimSpace(reason),
		auditID, nowEpoch, nowEpoch, cur.ID,
	); err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, fmt.Errorf("update hitl_approval %q: %w", cur.ID, err)
	}

	updated, err := s.getHITLApprovalTx(ctx, tx, cur.ID)
	if err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.HITLApproval{}, domain.ApprovalRecord{}, fmt.Errorf("commit resolve hitl_approval: %w", err)
	}
	return updated, auditRec, nil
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
	item.Status = domain.HITLApprovalStatus(status)
	item.TargetPaths = unmarshalJSONStringSlice(pathsRaw)
	item.Violations = unmarshalJSONMapSlice(violsRaw)
	item.Correlation = unmarshalJSONObj(corrRaw)
	if auditID.Valid {
		v := auditID.Int64
		item.ApprovalAuditID = &v
	}
	item.CreatedAt = epochToTime(createdEpoch)
	item.UpdatedAt = epochToTime(updatedEpoch)
	item.ResolvedAt = nullFloatToTimePtr(resolvedEpoch)
	return item, nil
}
