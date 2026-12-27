package tenant

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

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

// WorkRepo is the tenant-scoped repository for epics, stories, and
// story_dependencies.
type WorkRepo struct {
	repoBase
}

// UpsertEpic creates or updates an Epic keyed by (tenant_id, id) or
// (tenant_id, project, change_name).
func (r *WorkRepo) UpsertEpic(ctx context.Context, epic domain.Epic) (domain.Epic, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Epic{}, err
	}
	changeName := strings.TrimSpace(epic.ChangeName)
	if changeName == "" {
		return domain.Epic{}, domain.NewError(domain.ErrCodeValidation, "epic change_name is required")
	}
	project := strings.TrimSpace(epic.Project)
	id := epic.ID.Normalized().String()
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

	nowEpoch := timeToEpoch(r.now())

	var existingID string
	var createdEpoch float64
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id, created_at FROM epics WHERE tenant_id = ? AND (id = ? OR (project = ? AND change_name = ?)) LIMIT 1"),
		tid, id, project, changeName,
	).Scan(&existingID, &createdEpoch)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		metaJSON, mErr := marshalJSONObj(epic.Metadata)
		if mErr != nil {
			return domain.Epic{}, mErr
		}
		_, execErr := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				INSERT INTO epics
					(tenant_id, id, project, change_name, title, body, source, has_spec, depth, source_digest, metadata_json, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`),
			tid, id, project, changeName, title, epic.Body, string(src),
			boolToInt(epic.HasSpec), epic.Depth, strings.TrimSpace(epic.SourceDigest),
			metaJSON, nowEpoch, nowEpoch,
		)
		if execErr != nil {
			return domain.Epic{}, fmt.Errorf("insert epic %q: %w", id, execErr)
		}
		existingID = id
	case err != nil:
		return domain.Epic{}, fmt.Errorf("lookup epic %q: %w", id, err)
	default:
		metaJSON, mErr := marshalJSONObj(epic.Metadata)
		if mErr != nil {
			return domain.Epic{}, mErr
		}
		_, execErr := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				UPDATE epics
				SET title = ?, body = ?, source = ?, has_spec = ?, depth = ?, source_digest = ?, metadata_json = ?, updated_at = ?
				WHERE tenant_id = ? AND id = ?
			`),
			title, epic.Body, string(src), boolToInt(epic.HasSpec), epic.Depth,
			strings.TrimSpace(epic.SourceDigest), metaJSON, nowEpoch, tid, existingID,
		)
		if execErr != nil {
			return domain.Epic{}, fmt.Errorf("update epic %q: %w", existingID, execErr)
		}
	}
	return r.GetEpic(ctx, existingID)
}

// GetEpic retrieves an Epic by ID within the bound tenant.
func (r *WorkRepo) GetEpic(ctx context.Context, id string) (domain.Epic, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Epic{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, project, change_name, title, body, source, has_spec, depth, source_digest, metadata_json, created_at, updated_at
			FROM epics WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	epic, err := scanEpic(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Epic{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("epic %q not found", id))
	}
	return epic, err
}

// ListEpics returns tenant-scoped epics matching filter ordered by depth then change_name.
func (r *WorkRepo) ListEpics(ctx context.Context, filter EpicFilter) ([]domain.Epic, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if p := strings.TrimSpace(filter.Project); p != "" {
		clauses = append(clauses, "project = ?")
		args = append(args, p)
	}
	if filter.Source != "" {
		clauses = append(clauses, "source = ?")
		args = append(args, string(filter.Source))
	}
	query := "SELECT id, project, change_name, title, body, source, has_spec, depth, source_digest, metadata_json, created_at, updated_at FROM epics WHERE " +
		strings.Join(clauses, " AND ") +
		" ORDER BY depth ASC, change_name ASC, id ASC"

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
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

// CreateStory inserts a new story within the bound tenant. Fails with
// ErrCodeConflict if the (tenant_id, id) already exists.
func (r *WorkRepo) CreateStory(ctx context.Context, story domain.Story) (domain.Story, error) {
	tid, err := r.requireTenant()
	if err != nil {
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

	id := story.ID.Normalized().String()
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
	err = r.dbtx.QueryRowContext(ctx, r.rebind("SELECT id FROM stories WHERE tenant_id = ? AND id = ?"), tid, id).Scan(&exists)
	if err == nil {
		return domain.Story{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("story %q already exists", id))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.Story{}, fmt.Errorf("check story %q: %w", id, err)
	}

	coversJSON, err := marshalJSONSlice(story.Covers)
	if err != nil {
		return domain.Story{}, err
	}
	acJSON, err := marshalJSONSlice(story.AcceptanceCriteria)
	if err != nil {
		return domain.Story{}, err
	}
	delivJSON, err := marshalJSONSlice(story.DeliveredBy)
	if err != nil {
		return domain.Story{}, err
	}
	metaJSON, err := marshalJSONObj(story.Metadata)
	if err != nil {
		return domain.Story{}, err
	}
	nowEpoch := timeToEpoch(r.now())
	_, err = r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO stories (
				tenant_id, id, plan_key, epic_id, project, change_name, story_key, title, body,
				deliverable_kind, source, status, repository, review_mode, depth, has_spec,
				covers_json, acceptance_criteria_json, story_digest, approved_digest,
				needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
				created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		tid,
		id,
		strings.TrimSpace(story.PlanKey),
		story.EpicID.Normalized().String(),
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
		coversJSON,
		acJSON,
		strings.TrimSpace(story.StoryDigest),
		strings.TrimSpace(story.ApprovedDigest),
		boolToInt(story.NeedsReapproval),
		strings.TrimSpace(story.Supersedes),
		delivJSON,
		metaJSON,
		strings.TrimSpace(story.CreatedBy),
		nowEpoch,
		nowEpoch,
	)
	if err != nil {
		return domain.Story{}, fmt.Errorf("insert story %q: %w", id, err)
	}
	return r.GetStory(ctx, id)
}

// GetStory retrieves a story by ID within the bound tenant.
func (r *WorkRepo) GetStory(ctx context.Context, id string) (domain.Story, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Story{}, err
	}
	return getStoryByID(ctx, r.repoBase, tid, id)
}

func getStoryByID(ctx context.Context, b repoBase, tid, id string) (domain.Story, error) {
	row := b.dbtx.QueryRowContext(
		ctx,
		b.rebind(`
			SELECT id, plan_key, epic_id, project, change_name, story_key, title, body,
				deliverable_kind, source, status, repository, review_mode, depth, has_spec,
				covers_json, acceptance_criteria_json, story_digest, approved_digest,
				needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
				created_at, updated_at
			FROM stories WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	st, err := scanStory(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Story{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("story %q not found", id))
	}
	return st, err
}

// GetStoryByPlanKey retrieves a story by (tenant_id, project, plan_key).
func (r *WorkRepo) GetStoryByPlanKey(ctx context.Context, project, planKey string) (domain.Story, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Story{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, plan_key, epic_id, project, change_name, story_key, title, body,
				deliverable_kind, source, status, repository, review_mode, depth, has_spec,
				covers_json, acceptance_criteria_json, story_digest, approved_digest,
				needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
				created_at, updated_at
			FROM stories WHERE tenant_id = ? AND project = ? AND plan_key = ?
		`),
		tid, strings.TrimSpace(project), strings.TrimSpace(planKey),
	)
	st, err := scanStory(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Story{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("story %q in project %q not found", planKey, project))
	}
	return st, err
}

// ListStories returns tenant-scoped stories matching filter ordered by depth,
// change_name, id.
func (r *WorkRepo) ListStories(ctx context.Context, filter StoryFilter) ([]domain.Story, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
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
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY depth ASC, change_name ASC, id ASC LIMIT ?`
	args = append(args, limit)

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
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
// Human approval decisions (approve/reject/cancel) MUST go through
// ApprovalRepo.RecordApproval.
func (r *WorkRepo) UpdateStoryStatus(ctx context.Context, id string, next domain.StoryStatus) (domain.Story, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Story{}, err
	}
	cur, err := getStoryByID(ctx, r.repoBase, tid, id)
	if err != nil {
		return domain.Story{}, err
	}
	if err := domain.ValidateStoryTransition(cur.Status, next); err != nil {
		return domain.Story{}, err
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind("UPDATE stories SET status = ?, updated_at = ? WHERE tenant_id = ? AND id = ?"),
		string(next), timeToEpoch(r.now()), tid, cur.ID,
	); err != nil {
		return domain.Story{}, fmt.Errorf("update story status %q: %w", cur.ID, err)
	}
	return getStoryByID(ctx, r.repoBase, tid, cur.ID.String())
}

// ReplaceStoryDependencies replaces all outgoing blocker edges for blockedID
// within the bound tenant.
func (r *WorkRepo) ReplaceStoryDependencies(ctx context.Context, blockedID string, deps []domain.StoryDependency) error {
	tid, err := r.requireTenant()
	if err != nil {
		return err
	}
	bid := strings.TrimSpace(blockedID)
	if bid == "" {
		return domain.NewError(domain.ErrCodeValidation, "blocked_id is required")
	}
	if err := r.clearStoryDependencies(ctx, tid, bid); err != nil {
		return err
	}
	nowEpoch := timeToEpoch(r.now())
	for _, dep := range deps {
		blocker := dep.BlockerID.Normalized().String()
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
		if err := r.insertStoryDependency(ctx, tid, blocker, bid, kind, nowEpoch); err != nil {
			return err
		}
	}
	return nil
}

// ListStoryDependencies returns all tenant-scoped dependencies blocking
// blockedID (or all dependencies in the tenant when blockedID is empty).
func (r *WorkRepo) ListStoryDependencies(ctx context.Context, blockedID string) ([]domain.StoryDependency, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	var rows *sql.Rows
	if bid := strings.TrimSpace(blockedID); bid != "" {
		rows, err = r.dbtx.QueryContext(
			ctx,
			r.rebind("SELECT blocker_id, blocked_id, kind, created_at FROM story_dependencies WHERE tenant_id = ? AND blocked_id = ? ORDER BY kind ASC, blocker_id ASC"),
			tid, bid,
		)
	} else {
		rows, err = r.dbtx.QueryContext(
			ctx,
			r.rebind("SELECT blocker_id, blocked_id, kind, created_at FROM story_dependencies WHERE tenant_id = ? ORDER BY blocked_id ASC, kind ASC, blocker_id ASC"),
			tid,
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

// openSpecStoryInput carries normalized OpenSpec story fields for PlanSyncer.
type openSpecStoryInput struct {
	ID                 string
	PlanKey            string
	EpicID             string
	Project            string
	ChangeName         string
	StoryKey           string
	Title              string
	Body               string
	DeliverableKind    string
	Repository         string
	ReviewMode         string
	Depth              int
	HasSpec            bool
	Covers             []string
	AcceptanceCriteria []string
	Digest             string
	Supersedes         string
	DeliveredBy        []string
	Now                time.Time
}

type openSpecStorySyncOutcome struct {
	StoryID   string
	Preserved bool
	Staled    bool
}

func (r *WorkRepo) upsertOpenSpecStory(ctx context.Context, in openSpecStoryInput) (openSpecStorySyncOutcome, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return openSpecStorySyncOutcome{}, err
	}
	nowEpoch := timeToEpoch(in.Now)
	existing, lookupErr := r.GetStoryByPlanKey(ctx, in.Project, in.PlanKey)
	switch {
	case domain.IsCode(lookupErr, domain.ErrCodeNotFound):
		initialStatus := domain.StoryStatusDraft
		if len(in.DeliveredBy) > 0 {
			initialStatus = domain.StoryStatusDelivered
		}
		coversJSON, mErr := marshalJSONSlice(in.Covers)
		if mErr != nil {
			return openSpecStorySyncOutcome{}, mErr
		}
		acJSON, mErr := marshalJSONSlice(in.AcceptanceCriteria)
		if mErr != nil {
			return openSpecStorySyncOutcome{}, mErr
		}
		delivJSON, mErr := marshalJSONSlice(in.DeliveredBy)
		if mErr != nil {
			return openSpecStorySyncOutcome{}, mErr
		}
		if _, execErr := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				INSERT INTO stories (
					tenant_id, id, plan_key, epic_id, project, change_name, story_key, title, body,
					deliverable_kind, source, status, repository, review_mode, depth, has_spec,
					covers_json, acceptance_criteria_json, story_digest, approved_digest,
					needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
					created_at, updated_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'openspec', ?, ?, ?, ?, ?, ?, ?, ?, '', 0, ?, ?, '{}', 'plansync', ?, ?)
			`),
			tid, in.ID, in.PlanKey, in.EpicID, in.Project, in.ChangeName, in.StoryKey,
			collapseWhitespace(in.Title), in.Body, in.DeliverableKind, string(initialStatus),
			in.Repository, in.ReviewMode, in.Depth, boolToInt(in.HasSpec),
			coversJSON, acJSON,
			strings.TrimSpace(in.Digest), in.Supersedes, delivJSON,
			nowEpoch, nowEpoch,
		); execErr != nil {
			return openSpecStorySyncOutcome{}, fmt.Errorf("insert openspec story %q: %w", in.PlanKey, execErr)
		}
		return openSpecStorySyncOutcome{StoryID: in.ID}, nil
	case lookupErr != nil:
		return openSpecStorySyncOutcome{}, fmt.Errorf("lookup story %q: %w", in.PlanKey, lookupErr)
	default:
		nextStatus := existing.Status
		nextNeedsReapproval := existing.NeedsReapproval
		newDigest := strings.TrimSpace(in.Digest)
		outcome := openSpecStorySyncOutcome{StoryID: existing.ID.String()}

		if existing.StoryDigest == newDigest {
			outcome.Preserved = true
		} else if existing.Status != domain.StoryStatusDelivered {
			switch existing.Status {
			case domain.StoryStatusApproved, domain.StoryStatusQueued:
				nextStatus = domain.StoryStatusDraft
				nextNeedsReapproval = true
				outcome.Staled = true
			case domain.StoryStatusRunning:
				nextNeedsReapproval = true
				outcome.Staled = true
			default:
				if existing.ApprovedDigest != "" && existing.ApprovedDigest != newDigest {
					nextNeedsReapproval = true
					outcome.Staled = true
				}
			}
		}

		coversJSON, mErr := marshalJSONSlice(in.Covers)
		if mErr != nil {
			return openSpecStorySyncOutcome{}, mErr
		}
		acJSON, mErr := marshalJSONSlice(in.AcceptanceCriteria)
		if mErr != nil {
			return openSpecStorySyncOutcome{}, mErr
		}
		delivJSON, mErr := marshalJSONSlice(in.DeliveredBy)
		if mErr != nil {
			return openSpecStorySyncOutcome{}, mErr
		}
		if _, execErr := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				UPDATE stories
				SET epic_id = ?, change_name = ?, story_key = ?, title = ?, body = ?,
					deliverable_kind = ?, status = ?, repository = ?, review_mode = ?,
					depth = ?, has_spec = ?, covers_json = ?, acceptance_criteria_json = ?,
					story_digest = ?, needs_reapproval = ?, supersedes = ?,
					delivered_by_json = ?, updated_at = ?
				WHERE tenant_id = ? AND id = ?
			`),
			in.EpicID, in.ChangeName, in.StoryKey, collapseWhitespace(in.Title), in.Body,
			in.DeliverableKind, string(nextStatus), in.Repository, in.ReviewMode,
			in.Depth, boolToInt(in.HasSpec), coversJSON,
			acJSON, newDigest,
			boolToInt(nextNeedsReapproval), in.Supersedes, delivJSON,
			nowEpoch, tid, existing.ID,
		); execErr != nil {
			return openSpecStorySyncOutcome{}, fmt.Errorf("update openspec story %q: %w", existing.ID, execErr)
		}
		return outcome, nil
	}
}

func (r *WorkRepo) countOpenSpecStories(ctx context.Context, project string) (int, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return 0, err
	}
	var count int
	if err := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT COUNT(*)
			FROM stories
			WHERE tenant_id = ? AND project = ? AND source = 'openspec'
		`),
		tid, strings.TrimSpace(project),
	).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func (r *WorkRepo) clearStoryDependencies(ctx context.Context, tid, blockedID string) error {
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind("DELETE FROM story_dependencies WHERE tenant_id = ? AND blocked_id = ?"),
		tid, blockedID,
	); err != nil {
		return fmt.Errorf("clear dependencies for %q: %w", blockedID, err)
	}
	return nil
}

func (r *WorkRepo) insertStoryDependency(
	ctx context.Context,
	tid, blockerID, blockedID string,
	kind domain.StoryDependencyKind,
	createdEpoch float64,
) error {
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO story_dependencies (tenant_id, blocker_id, blocked_id, kind, created_at)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT (tenant_id, blocker_id, blocked_id, kind) DO NOTHING
		`),
		tid, blockerID, blockedID, string(kind), createdEpoch,
	); err != nil {
		return fmt.Errorf("insert dependency %q -> %q: %w", blockerID, blockedID, err)
	}
	return nil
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
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.Epic{}, fmt.Errorf("decode epic metadata: %w", err)
	}
	ep.Source = domain.StorySource(src)
	ep.HasSpec = hasSpec != 0
	ep.Metadata = meta
	ep.CreatedAt = epochToTime(createdEpoch)
	ep.UpdatedAt = epochToTime(updatedEpoch)
	return ep, nil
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
	covers, err := unmarshalJSONStringSlice(coversRaw)
	if err != nil {
		return domain.Story{}, fmt.Errorf("decode story covers: %w", err)
	}
	ac, err := unmarshalJSONStringSlice(acRaw)
	if err != nil {
		return domain.Story{}, fmt.Errorf("decode story acceptance_criteria: %w", err)
	}
	deliv, err := unmarshalJSONStringSlice(delivRaw)
	if err != nil {
		return domain.Story{}, fmt.Errorf("decode story delivered_by: %w", err)
	}
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.Story{}, fmt.Errorf("decode story metadata: %w", err)
	}
	st.Source = domain.StorySource(src)
	st.Status = domain.StoryStatus(status)
	st.HasSpec = hasSpec != 0
	st.NeedsReapproval = needsReapproval != 0
	st.Covers = covers
	st.AcceptanceCriteria = ac
	st.DeliveredBy = deliv
	st.Metadata = meta
	st.CreatedAt = epochToTime(createdEpoch)
	st.UpdatedAt = epochToTime(updatedEpoch)
	return st, nil
}
