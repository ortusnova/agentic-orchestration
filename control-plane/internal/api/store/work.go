package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// EpicFilter filters ListEpics results.
type EpicFilter struct {
	Project string
	Source  domain.StorySource
}

// StoryFilter filters ListStories results.
type StoryFilter struct {
	Project         string
	EpicID          string
	ChangeName      string
	Status          domain.StoryStatus
	Source          domain.StorySource
	NeedsReapproval *bool
	Limit           int
}

// ApprovalAuditFilter filters ListApprovalAudit results.
type ApprovalAuditFilter struct {
	StoryID   string
	GateID    string
	Principal string
	Limit     int
}

// UpsertEpic creates or updates an Epic keyed by ID (or project + change_name).
func (s *Store) UpsertEpic(ctx context.Context, epic domain.Epic) (domain.Epic, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Epic{}, err
	}
	return s.upsertEpicTx(ctx, s.db, epic)
}

func (s *Store) upsertEpicTx(ctx context.Context, q queryable, epic domain.Epic) (domain.Epic, error) {
	changeName := strings.TrimSpace(epic.ChangeName)
	if changeName == "" {
		return domain.Epic{}, domain.NewError(domain.ErrCodeValidation, "epic change_name is required")
	}
	project := strings.TrimSpace(epic.Project)
	id := strings.TrimSpace(epic.ID)
	if id == "" {
		if project != "" {
			id = project + ":" + changeName
		} else {
			id = changeName
		}
	}
	title := collapseWhitespace(epic.Title)
	if title == "" {
		title = changeName
	}
	src := epic.Source
	if src == "" {
		src = domain.StorySourceOpenSpec
	}
	if !domain.IsValidStorySource(src) {
		return domain.Epic{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid epic source %q", src))
	}

	now := s.now()
	nowEpoch := timeToEpoch(now)

	var existingID string
	var createdEpoch float64
	err := q.QueryRowContext(
		ctx,
		s.rebind("SELECT id, created_at FROM epics WHERE id = ? OR (project = ? AND change_name = ?) LIMIT 1"),
		id, project, changeName,
	).Scan(&existingID, &createdEpoch)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		_, execErr := q.ExecContext(
			ctx,
			s.rebind(`
				INSERT INTO epics
					(id, project, change_name, title, body, source, has_spec, depth, source_digest, metadata_json, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`),
			id, project, changeName, title, epic.Body, string(src),
			boolToInt(epic.HasSpec), epic.Depth, strings.TrimSpace(epic.SourceDigest),
			marshalJSONObj(epic.Metadata), nowEpoch, nowEpoch,
		)
		if execErr != nil {
			return domain.Epic{}, fmt.Errorf("insert epic %q: %w", id, execErr)
		}
		existingID = id
	case err != nil:
		return domain.Epic{}, fmt.Errorf("lookup epic %q: %w", id, err)
	default:
		_, execErr := q.ExecContext(
			ctx,
			s.rebind(`
				UPDATE epics
				SET title = ?, body = ?, source = ?, has_spec = ?, depth = ?, source_digest = ?, metadata_json = ?, updated_at = ?
				WHERE id = ?
			`),
			title, epic.Body, string(src), boolToInt(epic.HasSpec), epic.Depth,
			strings.TrimSpace(epic.SourceDigest), marshalJSONObj(epic.Metadata), nowEpoch, existingID,
		)
		if execErr != nil {
			return domain.Epic{}, fmt.Errorf("update epic %q: %w", existingID, execErr)
		}
	}
	return s.getEpicTx(ctx, q, existingID)
}

// GetEpic retrieves an Epic by ID.
func (s *Store) GetEpic(ctx context.Context, id string) (domain.Epic, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Epic{}, err
	}
	return s.getEpicTx(ctx, s.db, id)
}

func (s *Store) getEpicTx(ctx context.Context, q queryable, id string) (domain.Epic, error) {
	row := q.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT id, project, change_name, title, body, source, has_spec, depth, source_digest, metadata_json, created_at, updated_at
			FROM epics WHERE id = ?
		`),
		strings.TrimSpace(id),
	)
	epic, err := scanEpic(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Epic{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("epic %q not found", id))
	}
	return epic, err
}

// ListEpics returns epics matching filter ordered by depth then change_name.
func (s *Store) ListEpics(ctx context.Context, filter EpicFilter) ([]domain.Epic, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
	if p := strings.TrimSpace(filter.Project); p != "" {
		clauses = append(clauses, "project = ?")
		args = append(args, p)
	}
	if filter.Source != "" {
		clauses = append(clauses, "source = ?")
		args = append(args, string(filter.Source))
	}
	query := "SELECT id, project, change_name, title, body, source, has_spec, depth, source_digest, metadata_json, created_at, updated_at FROM epics"
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY depth ASC, change_name ASC, id ASC"

	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list epics: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.Epic
	for rows.Next() {
		ep, scanErr := scanEpic(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan epic: %w", scanErr)
		}
		out = append(out, ep)
	}
	return out, rows.Err()
}

type scanner interface {
	Scan(dest ...any) error
}

func scanEpic(sc scanner) (domain.Epic, error) {
	var ep domain.Epic
	var src string
	var hasSpec int
	var metaRaw string
	var createdEpoch, updatedEpoch float64
	err := sc.Scan(
		&ep.ID, &ep.Project, &ep.ChangeName, &ep.Title, &ep.Body, &src,
		&hasSpec, &ep.Depth, &ep.SourceDigest, &metaRaw, &createdEpoch, &updatedEpoch,
	)
	if err != nil {
		return domain.Epic{}, err
	}
	ep.Source = domain.StorySource(src)
	ep.HasSpec = hasSpec != 0
	ep.Metadata = unmarshalJSONObj(metaRaw)
	ep.CreatedAt = epochToTime(createdEpoch)
	ep.UpdatedAt = epochToTime(updatedEpoch)
	return ep, nil
}

// CreateStory inserts a new story (typically native Postgres stories created via
// UI/CLI/MCP). Fails with ErrCodeConflict if the ID already exists.
func (s *Store) CreateStory(ctx context.Context, story domain.Story) (domain.Story, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Story{}, err
	}
	title := collapseWhitespace(story.Title)
	if title == "" {
		return domain.Story{}, domain.NewError(domain.ErrCodeValidation, "story title is required")
	}
	src := story.Source
	if src == "" {
		src = domain.StorySourceNative
	}
	if !domain.IsValidStorySource(src) {
		return domain.Story{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid story source %q", src))
	}
	status := story.Status
	if status == "" {
		status = domain.StoryStatusDraft
	}
	if !domain.IsValidStoryStatus(status) {
		return domain.Story{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid story status %q", status))
	}

	id := strings.TrimSpace(story.ID)
	if id == "" {
		id = "story-" + randomHex(6)
	}
	delivKind := strings.TrimSpace(story.DeliverableKind)
	if delivKind == "" {
		delivKind = "story"
	}
	reviewMode := strings.TrimSpace(story.ReviewMode)
	if reviewMode == "" {
		reviewMode = "human"
	}

	var exists string
	err := s.db.QueryRowContext(ctx, s.rebind("SELECT id FROM stories WHERE id = ?"), id).Scan(&exists)
	if err == nil {
		return domain.Story{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("story %q already exists", id))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.Story{}, fmt.Errorf("check story %q: %w", id, err)
	}

	nowEpoch := timeToEpoch(s.now())
	_, err = s.db.ExecContext(
		ctx,
		s.rebind(`
			INSERT INTO stories (
				id, plan_key, epic_id, project, change_name, story_key, title, body,
				deliverable_kind, source, status, repository, review_mode, depth, has_spec,
				covers_json, acceptance_criteria_json, story_digest, approved_digest,
				needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
				created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		id,
		strings.TrimSpace(story.PlanKey),
		strings.TrimSpace(story.EpicID),
		strings.TrimSpace(story.Project),
		strings.TrimSpace(story.ChangeName),
		strings.TrimSpace(story.StoryKey),
		title,
		story.Body,
		delivKind,
		string(src),
		string(status),
		strings.TrimSpace(story.Repository),
		reviewMode,
		story.Depth,
		boolToInt(story.HasSpec),
		marshalJSONSlice(story.Covers),
		marshalJSONSlice(story.AcceptanceCriteria),
		strings.TrimSpace(story.StoryDigest),
		strings.TrimSpace(story.ApprovedDigest),
		boolToInt(story.NeedsReapproval),
		strings.TrimSpace(story.Supersedes),
		marshalJSONSlice(story.DeliveredBy),
		marshalJSONObj(story.Metadata),
		strings.TrimSpace(story.CreatedBy),
		nowEpoch,
		nowEpoch,
	)
	if err != nil {
		return domain.Story{}, fmt.Errorf("insert story %q: %w", id, err)
	}
	return s.GetStory(ctx, id)
}

// GetStory retrieves a story by ID.
func (s *Store) GetStory(ctx context.Context, id string) (domain.Story, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Story{}, err
	}
	return s.getStoryTx(ctx, s.db, id)
}

func (s *Store) getStoryTx(ctx context.Context, q queryable, id string) (domain.Story, error) {
	row := q.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT id, plan_key, epic_id, project, change_name, story_key, title, body,
				deliverable_kind, source, status, repository, review_mode, depth, has_spec,
				covers_json, acceptance_criteria_json, story_digest, approved_digest,
				needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
				created_at, updated_at
			FROM stories WHERE id = ?
		`),
		strings.TrimSpace(id),
	)
	st, err := scanStory(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Story{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("story %q not found", id))
	}
	return st, err
}

// GetStoryByPlanKey retrieves a story by (project, plan_key).
func (s *Store) GetStoryByPlanKey(ctx context.Context, project, planKey string) (domain.Story, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Story{}, err
	}
	return s.getStoryByPlanKeyTx(ctx, s.db, project, planKey)
}

func (s *Store) getStoryByPlanKeyTx(ctx context.Context, q queryable, project, planKey string) (domain.Story, error) {
	row := q.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT id, plan_key, epic_id, project, change_name, story_key, title, body,
				deliverable_kind, source, status, repository, review_mode, depth, has_spec,
				covers_json, acceptance_criteria_json, story_digest, approved_digest,
				needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
				created_at, updated_at
			FROM stories WHERE project = ? AND plan_key = ?
		`),
		strings.TrimSpace(project), strings.TrimSpace(planKey),
	)
	st, err := scanStory(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Story{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("story %q in project %q not found", planKey, project))
	}
	return st, err
}

// ListStories returns stories matching filter ordered by depth, change_name, id.
func (s *Store) ListStories(ctx context.Context, filter StoryFilter) ([]domain.Story, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
	if p := strings.TrimSpace(filter.Project); p != "" {
		clauses = append(clauses, "project = ?")
		args = append(args, p)
	}
	if e := strings.TrimSpace(filter.EpicID); e != "" {
		clauses = append(clauses, "epic_id = ?")
		args = append(args, e)
	}
	if c := strings.TrimSpace(filter.ChangeName); c != "" {
		clauses = append(clauses, "change_name = ?")
		args = append(args, c)
	}
	if filter.Status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, string(filter.Status))
	}
	if filter.Source != "" {
		clauses = append(clauses, "source = ?")
		args = append(args, string(filter.Source))
	}
	if filter.NeedsReapproval != nil {
		clauses = append(clauses, "needs_reapproval = ?")
		args = append(args, boolToInt(*filter.NeedsReapproval))
	}
	limit := filter.Limit
	if limit <= 0 || limit > 2000 {
		limit = 500
	}
	query := `
		SELECT id, plan_key, epic_id, project, change_name, story_key, title, body,
			deliverable_kind, source, status, repository, review_mode, depth, has_spec,
			covers_json, acceptance_criteria_json, story_digest, approved_digest,
			needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
			created_at, updated_at
		FROM stories
	`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY depth ASC, change_name ASC, id ASC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list stories: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.Story
	for rows.Next() {
		st, scanErr := scanStory(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan story: %w", scanErr)
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// UpdateStoryStatus transitions a story's execution lifecycle status (e.g.
// approved -> queued -> running -> delivered) enforcing domain transition rules.
// Human approval decisions (approve/reject/cancel) MUST go through RecordApproval.
func (s *Store) UpdateStoryStatus(ctx context.Context, id string, next domain.StoryStatus) (domain.Story, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Story{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Story{}, fmt.Errorf("begin update story status: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := s.getStoryTx(ctx, tx, id)
	if err != nil {
		return domain.Story{}, err
	}
	if err := domain.ValidateStoryTransition(cur.Status, next); err != nil {
		return domain.Story{}, err
	}
	if _, err := tx.ExecContext(
		ctx,
		s.rebind("UPDATE stories SET status = ?, updated_at = ? WHERE id = ?"),
		string(next), timeToEpoch(s.now()), cur.ID,
	); err != nil {
		return domain.Story{}, fmt.Errorf("update story status %q: %w", cur.ID, err)
	}
	updated, err := s.getStoryTx(ctx, tx, cur.ID)
	if err != nil {
		return domain.Story{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.Story{}, fmt.Errorf("commit update story status: %w", err)
	}
	return updated, nil
}

// ReplaceStoryDependencies replaces all outgoing blocker edges for blockedID
// inside a single transaction.
func (s *Store) ReplaceStoryDependencies(ctx context.Context, blockedID string, deps []domain.StoryDependency) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	bid := strings.TrimSpace(blockedID)
	if bid == "" {
		return domain.NewError(domain.ErrCodeValidation, "blocked_id is required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin replace dependencies: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, s.rebind("DELETE FROM story_dependencies WHERE blocked_id = ?"), bid); err != nil {
		return fmt.Errorf("clear dependencies for %q: %w", bid, err)
	}
	nowEpoch := timeToEpoch(s.now())
	for _, dep := range deps {
		blocker := strings.TrimSpace(dep.BlockerID)
		if blocker == "" {
			return domain.NewError(domain.ErrCodeValidation, "blocker_id is required")
		}
		kind := dep.Kind
		if kind == "" {
			kind = domain.DependencyBlocks
		}
		if !domain.IsValidDependencyKind(kind) {
			return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid dependency kind %q", kind))
		}
		if _, err := tx.ExecContext(
			ctx,
			s.rebind(`
				INSERT INTO story_dependencies (blocker_id, blocked_id, kind, created_at)
				VALUES (?, ?, ?, ?)
				ON CONFLICT (blocker_id, blocked_id, kind) DO NOTHING
			`),
			blocker, bid, string(kind), nowEpoch,
		); err != nil {
			return fmt.Errorf("insert dependency %q -> %q: %w", blocker, bid, err)
		}
	}
	return tx.Commit()
}

// ListStoryDependencies returns all dependencies blocking blockedID (or all
// dependencies in the store when blockedID is empty).
func (s *Store) ListStoryDependencies(ctx context.Context, blockedID string) ([]domain.StoryDependency, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var rows *sql.Rows
	var err error
	if bid := strings.TrimSpace(blockedID); bid != "" {
		rows, err = s.db.QueryContext(
			ctx,
			s.rebind("SELECT blocker_id, blocked_id, kind, created_at FROM story_dependencies WHERE blocked_id = ? ORDER BY kind ASC, blocker_id ASC"),
			bid,
		)
	} else {
		rows, err = s.db.QueryContext(
			ctx,
			"SELECT blocker_id, blocked_id, kind, created_at FROM story_dependencies ORDER BY blocked_id ASC, kind ASC, blocker_id ASC",
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list story dependencies: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.StoryDependency
	for rows.Next() {
		var dep domain.StoryDependency
		var kind string
		var createdEpoch float64
		if scanErr := rows.Scan(&dep.BlockerID, &dep.BlockedID, &kind, &createdEpoch); scanErr != nil {
			return nil, fmt.Errorf("scan story dependency: %w", scanErr)
		}
		dep.Kind = domain.StoryDependencyKind(kind)
		dep.CreatedAt = epochToTime(createdEpoch)
		out = append(out, dep)
	}
	return out, rows.Err()
}

// RecordApproval enforces fail-closed approver RBAC authorization, validates
// the story status transition, updates stories.status (and approved_digest /
// needs_reapproval on approve), and appends an immutable row to approval_audit
// in one atomic SQL transaction.
func (s *Store) RecordApproval(ctx context.Context, principal domain.Principal, req domain.DecisionRequest) (domain.Story, domain.ApprovalRecord, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}
	// Pre-validate principal & request fail-closed before touching the DB.
	if err := domain.ValidateDecision(principal, req); err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}
	storyID := strings.TrimSpace(req.StoryID)
	if storyID == "" {
		return domain.Story{}, domain.ApprovalRecord{}, domain.NewError(domain.ErrCodeValidation, "story_id is required for story approval")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, fmt.Errorf("begin record approval: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	story, err := s.getStoryTx(ctx, tx, storyID)
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}

	fullReq := req
	fullReq.StoryID = story.ID
	fullReq.CurrentStatus = story.Status
	if strings.TrimSpace(fullReq.StoryDigest) == "" {
		fullReq.StoryDigest = story.StoryDigest
	}

	now := s.now()
	auditRec, err := domain.NewApprovalRecord(principal, fullReq, now)
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}
	targetStatus, err := domain.TargetStoryStatus(auditRec.Decision)
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}

	auditID, err := s.insertApprovalAuditTx(ctx, tx, auditRec)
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

	if _, err := tx.ExecContext(
		ctx,
		s.rebind(`
			UPDATE stories
			SET status = ?, approved_digest = ?, needs_reapproval = ?, updated_at = ?
			WHERE id = ?
		`),
		string(targetStatus), approvedDigest, boolToInt(needsReapproval), timeToEpoch(now), story.ID,
	); err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, fmt.Errorf("update story %q approval status: %w", story.ID, err)
	}

	updatedStory, err := s.getStoryTx(ctx, tx, story.ID)
	if err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.Story{}, domain.ApprovalRecord{}, fmt.Errorf("commit record approval: %w", err)
	}
	return updatedStory, auditRec, nil
}

func (s *Store) insertApprovalAuditTx(ctx context.Context, q queryable, rec domain.ApprovalRecord) (int64, error) {
	roleStrs := make([]string, 0, len(rec.Roles))
	for _, r := range rec.Roles {
		roleStrs = append(roleStrs, string(r))
	}
	query := s.rebind(`
		INSERT INTO approval_audit
			(story_id, gate_id, principal, principal_key, principal_name, roles_json, auth_method, amr_json, decision, reason, story_digest, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		RETURNING id
	`)
	var id int64
	err := q.QueryRowContext(
		ctx,
		query,
		rec.StoryID,
		rec.GateID,
		rec.Principal,
		rec.PrincipalKey,
		rec.PrincipalName,
		marshalJSONSlice(roleStrs),
		string(rec.AuthMethod),
		marshalJSONSlice(rec.AMR),
		string(rec.Decision),
		rec.Reason,
		rec.StoryDigest,
		timeToEpoch(rec.CreatedAt),
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("insert approval_audit: %w", err)
	}
	return id, nil
}

// ListApprovalAudit returns immutable append-only approval audit records
// matching filter ordered chronologically by id ASC.
func (s *Store) ListApprovalAudit(ctx context.Context, filter ApprovalAuditFilter) ([]domain.ApprovalRecord, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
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
	`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY id ASC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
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
		rec.Roles = unmarshalJSONRoleSlice(rolesRaw)
		rec.AuthMethod = domain.AuthMethod(authMethod)
		rec.AMR = unmarshalJSONStringSlice(amrRaw)
		rec.Decision = domain.ApprovalDecision(decision)
		rec.CreatedAt = epochToTime(createdEpoch)
		out = append(out, rec)
	}
	return out, rows.Err()
}

func scanStory(sc scanner) (domain.Story, error) {
	var st domain.Story
	var src, status string
	var hasSpec, needsReapproval int
	var coversRaw, acRaw, delivRaw, metaRaw string
	var createdEpoch, updatedEpoch float64
	err := sc.Scan(
		&st.ID, &st.PlanKey, &st.EpicID, &st.Project, &st.ChangeName, &st.StoryKey,
		&st.Title, &st.Body, &st.DeliverableKind, &src, &status, &st.Repository,
		&st.ReviewMode, &st.Depth, &hasSpec, &coversRaw, &acRaw, &st.StoryDigest,
		&st.ApprovedDigest, &needsReapproval, &st.Supersedes, &delivRaw, &metaRaw,
		&st.CreatedBy, &createdEpoch, &updatedEpoch,
	)
	if err != nil {
		return domain.Story{}, err
	}
	st.Source = domain.StorySource(src)
	st.Status = domain.StoryStatus(status)
	st.HasSpec = hasSpec != 0
	st.NeedsReapproval = needsReapproval != 0
	st.Covers = unmarshalJSONStringSlice(coversRaw)
	st.AcceptanceCriteria = unmarshalJSONStringSlice(acRaw)
	st.DeliveredBy = unmarshalJSONStringSlice(delivRaw)
	st.Metadata = unmarshalJSONObj(metaRaw)
	st.CreatedAt = epochToTime(createdEpoch)
	st.UpdatedAt = epochToTime(updatedEpoch)
	return st, nil
}
