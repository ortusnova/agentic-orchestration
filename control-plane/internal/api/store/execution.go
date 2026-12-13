package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// DeliveryFilter filters ListDeliveries results.
type DeliveryFilter struct {
	Project    string
	ChangeName string
	PlanKey    string
	Repository string
	Source     domain.DeliverySource
	Limit      int
}

// WorkstreamFilter filters ListWorkstreams results.
type WorkstreamFilter struct {
	Project string
	PlanKey string
	Status  domain.WorkstreamStatus
	Kind    string
}

// AttentionFilter filters ListAttentionItems results.
type AttentionFilter struct {
	Kind            domain.AttentionKind
	Category        domain.AttentionCategory
	Severity        domain.AttentionSeverity
	Project         string
	IncludeResolved bool
}

// ReconcileResult reports how many backlog attention items were upserted or resolved.
type ReconcileResult struct {
	Upserted int
	Resolved int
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
}

// GoalFilter filters ListGoals results.
type GoalFilter struct {
	Status  domain.GoalStatus
	Project string
}

// ForgeSyncUpdate specifies a monotonic update to forge_sync_state.
type ForgeSyncUpdate struct {
	ForgeKind       domain.ForgeKind
	Repository      string
	CursorUpdatedAt *string
	LastPRNumber    *int
	LastDeliveryID  *string
	LastWebhookAt   *time.Time
	LastPollAt      *time.Time
	LastError       *string
	SyncedDelta     int
}

// ---------------------------------------------------------------------------
// Deliveries
// ---------------------------------------------------------------------------

// RecordDelivery idempotently records a merged PR delivery keyed by
// (plan_key, repository, pr_number). Returns (record, created, err).
func (s *Store) RecordDelivery(ctx context.Context, d domain.Delivery) (domain.Delivery, bool, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Delivery{}, false, err
	}
	planKey := strings.ToLower(strings.TrimSpace(d.PlanKey))
	changeName, storyID, ok := strings.Cut(planKey, "/")
	if !ok || changeName == "" || storyID == "" {
		return domain.Delivery{}, false, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid plan_key %q", d.PlanKey))
	}
	repo := strings.TrimSpace(d.Repository)
	if !strings.Contains(repo, "/") {
		return domain.Delivery{}, false, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid repository %q", d.Repository))
	}
	if d.PRNumber <= 0 {
		return domain.Delivery{}, false, domain.NewError(domain.ErrCodeValidation, "pr_number must be positive")
	}
	if !domain.IsValidDeliveryAttribution(d.Attribution) {
		return domain.Delivery{}, false, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid attribution %q", d.Attribution))
	}
	if !domain.IsValidDeliverySource(d.Source) {
		return domain.Delivery{}, false, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid source %q", d.Source))
	}
	forgeKind := d.ForgeKind
	if forgeKind == "" {
		forgeKind = domain.ForgeKindGitHub
	}
	if !domain.IsValidForgeKind(forgeKind) {
		return domain.Delivery{}, false, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid forge_kind %q", forgeKind))
	}

	prRef := strings.TrimSpace(d.PRRef)
	if prRef == "" {
		prRef = fmt.Sprintf("%s#%d", repo, d.PRNumber)
	}
	nowEpoch := timeToEpoch(s.now())

	res, err := s.db.ExecContext(
		ctx,
		s.rebind(`
			INSERT INTO deliveries (
				project, plan_key, change_name, story_id, forge_kind, repository, pr_number, pr_ref,
				pr_url, pr_title, head_branch, merge_commit_sha, attribution, source, delivery_id,
				merged_at, recorded_at, metadata_json
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (plan_key, repository, pr_number) DO NOTHING
		`),
		strings.TrimSpace(d.Project), planKey, changeName, storyID, string(forgeKind), repo, d.PRNumber, prRef,
		strings.TrimSpace(d.PRURL), strings.TrimSpace(d.PRTitle), strings.TrimSpace(d.HeadBranch),
		strings.TrimSpace(d.MergeCommitSHA), string(d.Attribution), string(d.Source),
		strings.TrimSpace(d.DeliveryID), strings.TrimSpace(d.MergedAt), nowEpoch, marshalJSONObj(d.Metadata),
	)
	if err != nil {
		return domain.Delivery{}, false, fmt.Errorf("record delivery: %w", err)
	}
	affected, _ := res.RowsAffected()

	row := s.db.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT id, project, plan_key, change_name, story_id, forge_kind, repository, pr_number, pr_ref,
				pr_url, pr_title, head_branch, merge_commit_sha, attribution, source, delivery_id,
				merged_at, recorded_at, metadata_json
			FROM deliveries WHERE plan_key = ? AND repository = ? AND pr_number = ?
		`),
		planKey, repo, d.PRNumber,
	)
	rec, err := scanDelivery(row)
	if err != nil {
		return domain.Delivery{}, false, fmt.Errorf("fetch recorded delivery: %w", err)
	}
	return rec, affected > 0, nil
}

// ListDeliveries lists recorded merged PR deliveries ordered by recorded_at DESC.
func (s *Store) ListDeliveries(ctx context.Context, filter DeliveryFilter) ([]domain.Delivery, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
	if p := strings.TrimSpace(filter.Project); p != "" {
		clauses = append(clauses, "project = ?")
		args = append(args, p)
	}
	if c := strings.ToLower(strings.TrimSpace(filter.ChangeName)); c != "" {
		clauses = append(clauses, "change_name = ?")
		args = append(args, c)
	}
	if pk := strings.ToLower(strings.TrimSpace(filter.PlanKey)); pk != "" {
		clauses = append(clauses, "plan_key = ?")
		args = append(args, pk)
	}
	if r := strings.TrimSpace(filter.Repository); r != "" {
		clauses = append(clauses, "repository = ?")
		args = append(args, r)
	}
	if filter.Source != "" {
		clauses = append(clauses, "source = ?")
		args = append(args, string(filter.Source))
	}
	limit := filter.Limit
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	query := `
		SELECT id, project, plan_key, change_name, story_id, forge_kind, repository, pr_number, pr_ref,
			pr_url, pr_title, head_branch, merge_commit_sha, attribution, source, delivery_id,
			merged_at, recorded_at, metadata_json
		FROM deliveries
	`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY recorded_at DESC, id DESC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.Delivery
	for rows.Next() {
		d, scanErr := scanDelivery(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan delivery: %w", scanErr)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// DeliveredPlanKeys returns the distinct set of plan_keys recorded as delivered.
func (s *Store) DeliveredPlanKeys(ctx context.Context, project string) (map[string]struct{}, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var rows *sql.Rows
	var err error
	if p := strings.TrimSpace(project); p != "" {
		rows, err = s.db.QueryContext(ctx, s.rebind("SELECT DISTINCT plan_key FROM deliveries WHERE project = ? OR project = ''"), p)
	} else {
		rows, err = s.db.QueryContext(ctx, "SELECT DISTINCT plan_key FROM deliveries")
	}
	if err != nil {
		return nil, fmt.Errorf("query delivered plan keys: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make(map[string]struct{})
	for rows.Next() {
		var key string
		if scanErr := rows.Scan(&key); scanErr != nil {
			return nil, fmt.Errorf("scan delivered plan key: %w", scanErr)
		}
		out[key] = struct{}{}
	}
	return out, rows.Err()
}

func scanDelivery(sc scanner) (domain.Delivery, error) {
	var d domain.Delivery
	var forgeKind, attr, src, metaRaw string
	var recordedEpoch float64
	err := sc.Scan(
		&d.ID, &d.Project, &d.PlanKey, &d.ChangeName, &d.StoryID, &forgeKind, &d.Repository,
		&d.PRNumber, &d.PRRef, &d.PRURL, &d.PRTitle, &d.HeadBranch, &d.MergeCommitSHA,
		&attr, &src, &d.DeliveryID, &d.MergedAt, &recordedEpoch, &metaRaw,
	)
	if err != nil {
		return domain.Delivery{}, err
	}
	d.ForgeKind = domain.ForgeKind(forgeKind)
	d.Attribution = domain.DeliveryAttribution(attr)
	d.Source = domain.DeliverySource(src)
	d.RecordedAt = epochToTime(recordedEpoch)
	d.Metadata = unmarshalJSONObj(metaRaw)
	return d, nil
}

// ---------------------------------------------------------------------------
// Forge sync state & webhook idempotency
// ---------------------------------------------------------------------------

// RecordWebhookEvent inserts a webhook delivery ID once for replay
// deduplication. Returns true if the event is new, false on replay.
// Strictly preserves the invariant that webhook ingestion NEVER advances
// forge_sync_state.cursor_updated_at or last_pr_number.
func (s *Store) RecordWebhookEvent(ctx context.Context, evt domain.ForgeWebhookEvent) (bool, error) {
	if err := s.checkOpen(); err != nil {
		return false, err
	}
	if !domain.IsValidForgeKind(evt.ForgeKind) {
		return false, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid forge_kind %q", evt.ForgeKind))
	}
	did := strings.TrimSpace(evt.DeliveryID)
	if did == "" {
		return false, domain.NewError(domain.ErrCodeValidation, "delivery_id is required")
	}
	status := strings.TrimSpace(evt.Status)
	if status == "" {
		status = "processed"
	}
	nowEpoch := timeToEpoch(s.now())
	res, err := s.db.ExecContext(
		ctx,
		s.rebind(`
			INSERT INTO forge_webhook_events
				(forge_kind, delivery_id, event_type, repository, payload_sha256, status, received_at)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (forge_kind, delivery_id) DO NOTHING
		`),
		string(evt.ForgeKind), did, strings.TrimSpace(evt.EventType), strings.TrimSpace(evt.Repository),
		strings.TrimSpace(evt.PayloadSHA256), status, nowEpoch,
	)
	if err != nil {
		return false, fmt.Errorf("record webhook event: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// RecordWebhookReceipt records receipt of a webhook delivery on forge_sync_state
// while strictly leaving cursor_updated_at and last_pr_number untouched.
func (s *Store) RecordWebhookReceipt(ctx context.Context, forgeKind domain.ForgeKind, repo, deliveryID string) (domain.ForgeSyncState, error) {
	now := s.now()
	return s.UpdateForgeSyncState(ctx, ForgeSyncUpdate{
		ForgeKind:      forgeKind,
		Repository:     repo,
		LastDeliveryID: &deliveryID,
		LastWebhookAt:  &now,
	})
}

// GetForgeSyncState retrieves sync state for (forge_kind, repository).
func (s *Store) GetForgeSyncState(ctx context.Context, forgeKind domain.ForgeKind, repo string) (domain.ForgeSyncState, error) {
	if err := s.checkOpen(); err != nil {
		return domain.ForgeSyncState{}, err
	}
	row := s.db.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
				last_webhook_at, last_poll_at, last_error, synced_count, updated_at
			FROM forge_sync_state WHERE forge_kind = ? AND repository = ?
		`),
		string(forgeKind), strings.TrimSpace(repo),
	)
	st, err := scanForgeSyncState(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ForgeSyncState{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("forge sync state for %s/%s not found", forgeKind, repo))
	}
	return st, err
}

// ListForgeSyncStates lists forge_sync_state rows optionally filtered by forgeKind or repo.
func (s *Store) ListForgeSyncStates(ctx context.Context, forgeKind domain.ForgeKind, repo string) ([]domain.ForgeSyncState, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
	if forgeKind != "" {
		clauses = append(clauses, "forge_kind = ?")
		args = append(args, string(forgeKind))
	}
	if r := strings.TrimSpace(repo); r != "" {
		clauses = append(clauses, "repository = ?")
		args = append(args, r)
	}
	query := `
		SELECT forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
			last_webhook_at, last_poll_at, last_error, synced_count, updated_at
		FROM forge_sync_state
	`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY forge_kind ASC, repository ASC"

	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list forge_sync_state: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.ForgeSyncState
	for rows.Next() {
		st, scanErr := scanForgeSyncState(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan forge_sync_state: %w", scanErr)
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// UpdateForgeSyncState monotonically advances poll cursor and sync telemetry
// for (forge_kind, repository) inside a transaction.
func (s *Store) UpdateForgeSyncState(ctx context.Context, upd ForgeSyncUpdate) (domain.ForgeSyncState, error) {
	if err := s.checkOpen(); err != nil {
		return domain.ForgeSyncState{}, err
	}
	if !domain.IsValidForgeKind(upd.ForgeKind) {
		return domain.ForgeSyncState{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid forge_kind %q", upd.ForgeKind))
	}
	repo := strings.TrimSpace(upd.Repository)
	if !strings.Contains(repo, "/") {
		return domain.ForgeSyncState{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid repository %q", upd.Repository))
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.ForgeSyncState{}, fmt.Errorf("begin update forge_sync_state: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	nowEpoch := timeToEpoch(s.now())
	row := tx.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
				last_webhook_at, last_poll_at, last_error, synced_count, updated_at
			FROM forge_sync_state WHERE forge_kind = ? AND repository = ?
		`),
		string(upd.ForgeKind), repo,
	)
	existing, err := scanForgeSyncState(row)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		newCursor := ""
		if upd.CursorUpdatedAt != nil {
			newCursor = strings.TrimSpace(*upd.CursorUpdatedAt)
		}
		newPR := 0
		if upd.LastPRNumber != nil {
			newPR = *upd.LastPRNumber
		}
		newDeliv := ""
		if upd.LastDeliveryID != nil {
			newDeliv = strings.TrimSpace(*upd.LastDeliveryID)
		}
		newErr := ""
		if upd.LastError != nil {
			newErr = strings.TrimSpace(*upd.LastError)
		}
		newCount := max(0, upd.SyncedDelta)
		if _, execErr := tx.ExecContext(
			ctx,
			s.rebind(`
				INSERT INTO forge_sync_state
					(forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
					 last_webhook_at, last_poll_at, last_error, synced_count, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`),
			string(upd.ForgeKind), repo, newCursor, newPR, newDeliv,
			nullableTimeToEpoch(upd.LastWebhookAt), nullableTimeToEpoch(upd.LastPollAt),
			newErr, newCount, nowEpoch,
		); execErr != nil {
			return domain.ForgeSyncState{}, fmt.Errorf("insert forge_sync_state: %w", execErr)
		}
	case err != nil:
		return domain.ForgeSyncState{}, fmt.Errorf("lookup forge_sync_state: %w", err)
	default:
		curCursor := existing.CursorUpdatedAt
		candCursor := ""
		if upd.CursorUpdatedAt != nil {
			candCursor = strings.TrimSpace(*upd.CursorUpdatedAt)
		}
		curPR := existing.LastPRNumber
		var newCursor string
		var newPR int
		switch {
		case candCursor != "" && candCursor > curCursor:
			newCursor = candCursor
			if upd.LastPRNumber != nil {
				newPR = *upd.LastPRNumber
			}
		case candCursor != "" && candCursor == curCursor:
			newCursor = curCursor
			if upd.LastPRNumber != nil {
				newPR = max(curPR, *upd.LastPRNumber)
			} else {
				newPR = curPR
			}
		default:
			newCursor = curCursor
			if curCursor == "" && upd.LastPRNumber != nil {
				newPR = max(curPR, *upd.LastPRNumber)
			} else {
				newPR = curPR
			}
		}

		newDeliv := existing.LastDeliveryID
		if upd.LastDeliveryID != nil && strings.TrimSpace(*upd.LastDeliveryID) != "" {
			newDeliv = strings.TrimSpace(*upd.LastDeliveryID)
		}
		newWh := existing.LastWebhookAt
		if upd.LastWebhookAt != nil {
			newWh = upd.LastWebhookAt
		}
		newPoll := existing.LastPollAt
		if upd.LastPollAt != nil {
			newPoll = upd.LastPollAt
		}
		newErr := existing.LastError
		if upd.LastError != nil {
			newErr = strings.TrimSpace(*upd.LastError)
		}
		newCount := existing.SyncedCount + max(0, upd.SyncedDelta)

		if _, execErr := tx.ExecContext(
			ctx,
			s.rebind(`
				UPDATE forge_sync_state
				SET cursor_updated_at = ?, last_pr_number = ?, last_delivery_id = ?,
					last_webhook_at = ?, last_poll_at = ?, last_error = ?,
					synced_count = ?, updated_at = ?
				WHERE forge_kind = ? AND repository = ?
			`),
			newCursor, newPR, newDeliv,
			nullableTimeToEpoch(newWh), nullableTimeToEpoch(newPoll),
			newErr, newCount, nowEpoch, string(upd.ForgeKind), repo,
		); execErr != nil {
			return domain.ForgeSyncState{}, fmt.Errorf("update forge_sync_state: %w", execErr)
		}
	}

	outRow := tx.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
				last_webhook_at, last_poll_at, last_error, synced_count, updated_at
			FROM forge_sync_state WHERE forge_kind = ? AND repository = ?
		`),
		string(upd.ForgeKind), repo,
	)
	updated, err := scanForgeSyncState(outRow)
	if err != nil {
		return domain.ForgeSyncState{}, fmt.Errorf("fetch updated forge_sync_state: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return domain.ForgeSyncState{}, fmt.Errorf("commit forge_sync_state: %w", err)
	}
	return updated, nil
}

func scanForgeSyncState(sc scanner) (domain.ForgeSyncState, error) {
	var st domain.ForgeSyncState
	var fk string
	var whEpoch, pollEpoch sql.NullFloat64
	var updatedEpoch float64
	err := sc.Scan(
		&fk, &st.Repository, &st.CursorUpdatedAt, &st.LastPRNumber, &st.LastDeliveryID,
		&whEpoch, &pollEpoch, &st.LastError, &st.SyncedCount, &updatedEpoch,
	)
	if err != nil {
		return domain.ForgeSyncState{}, err
	}
	st.ForgeKind = domain.ForgeKind(fk)
	st.LastWebhookAt = nullFloatToTimePtr(whEpoch)
	st.LastPollAt = nullFloatToTimePtr(pollEpoch)
	st.UpdatedAt = epochToTime(updatedEpoch)
	return st, nil
}

// ---------------------------------------------------------------------------
// Attention items, backlog reconciliation, and RBAC gate resolution
// ---------------------------------------------------------------------------

// CreateAttentionItem idempotently creates a pending attention item.
// Returns (item, created, err).
func (s *Store) CreateAttentionItem(ctx context.Context, item domain.AttentionItem) (domain.AttentionItem, bool, error) {
	if err := s.checkOpen(); err != nil {
		return domain.AttentionItem{}, false, err
	}
	kind := domain.AttentionKind(strings.ToLower(strings.TrimSpace(string(item.Kind))))
	if !domain.IsValidAttentionKind(kind) {
		return domain.AttentionItem{}, false, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid attention kind %q", item.Kind))
	}
	cat := item.Category
	if cat == "" {
		if domain.IsBacklogAttentionKind(kind) {
			cat = domain.AttentionCategoryBacklog
		} else {
			cat = domain.AttentionCategoryRuntime
		}
	}
	if !domain.IsValidAttentionCategory(cat) {
		return domain.AttentionItem{}, false, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid category %q", cat))
	}
	title := collapseWhitespace(item.Title)
	if title == "" {
		return domain.AttentionItem{}, false, domain.NewError(domain.ErrCodeValidation, "attention item title is required")
	}
	mode := item.DecisionMode
	if mode == "" {
		mode = domain.DecisionModeRuntimeHITL
	}
	if !domain.IsValidDecisionMode(mode) {
		return domain.AttentionItem{}, false, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid decision_mode %q", mode))
	}
	iid := strings.TrimSpace(item.ID)
	if iid == "" {
		iid = strings.ReplaceAll(string(kind), "_", "-") + "-" + randomHex(4)
	}
	gid := strings.TrimSpace(item.GateID)
	if gid == "" {
		gid = iid
	}
	sev := domain.NormalizeSeverity(string(item.Severity))
	nowEpoch := timeToEpoch(s.now())

	existing, err := s.GetAttentionItem(ctx, iid)
	if err == nil && existing.ID == iid {
		return existing, false, nil
	}
	if err != nil && !domain.IsCode(err, domain.ErrCodeNotFound) {
		return domain.AttentionItem{}, false, err
	}

	_, err = s.db.ExecContext(
		ctx,
		s.rebind(`
			INSERT INTO attention_items (
				id, kind, category, source, severity, title, summary, status, decision_mode, decision_command,
				workstream_id, gate_id, project, environment, url, dedup_key, metadata_json, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		iid, string(kind), string(cat), strings.TrimSpace(item.Source), string(sev), title,
		strings.TrimSpace(item.Summary), string(mode), strings.TrimSpace(item.DecisionCommand),
		strings.TrimSpace(item.WorkstreamID), gid, strings.TrimSpace(item.Project),
		strings.TrimSpace(item.Environment), strings.TrimSpace(item.URL),
		strings.TrimSpace(item.DedupKey), marshalJSONObj(item.Metadata), nowEpoch, nowEpoch,
	)
	if err != nil {
		return domain.AttentionItem{}, false, fmt.Errorf("insert attention_item %q: %w", iid, err)
	}
	created, err := s.GetAttentionItem(ctx, iid)
	if err != nil {
		return domain.AttentionItem{}, false, err
	}
	return created, true, nil
}

// GetAttentionItem fetches an attention item by id or gate_id.
func (s *Store) GetAttentionItem(ctx context.Context, itemOrGateID string) (domain.AttentionItem, error) {
	if err := s.checkOpen(); err != nil {
		return domain.AttentionItem{}, err
	}
	return s.getAttentionItemTx(ctx, s.db, itemOrGateID)
}

func (s *Store) getAttentionItemTx(ctx context.Context, q queryable, itemOrGateID string) (domain.AttentionItem, error) {
	key := strings.TrimSpace(itemOrGateID)
	row := q.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT id, kind, category, source, severity, title, summary, status, decision_mode,
				decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
				metadata_json, created_at, updated_at, resolved_at, resolved_by, resolution, resolution_reason
			FROM attention_items WHERE gate_id = ? OR id = ? LIMIT 1
		`),
		key, key,
	)
	it, err := scanAttentionItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.AttentionItem{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("attention item %q not found", itemOrGateID))
	}
	return it, err
}

// ListAttentionItems lists attention items filtered by filter and ranked
// deterministically via domain.RankAttentionItems.
func (s *Store) ListAttentionItems(ctx context.Context, filter AttentionFilter) ([]domain.AttentionItem, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
	if !filter.IncludeResolved {
		clauses = append(clauses, "status = 'pending'")
	}
	if filter.Kind != "" {
		clauses = append(clauses, "kind = ?")
		args = append(args, strings.ToLower(strings.TrimSpace(string(filter.Kind))))
	}
	if filter.Category != "" {
		clauses = append(clauses, "category = ?")
		args = append(args, strings.ToLower(strings.TrimSpace(string(filter.Category))))
	}
	if filter.Severity != "" {
		clauses = append(clauses, "severity = ?")
		args = append(args, string(domain.NormalizeSeverity(string(filter.Severity))))
	}
	if p := strings.TrimSpace(filter.Project); p != "" {
		clauses = append(clauses, "project = ?")
		args = append(args, p)
	}
	query := `
		SELECT id, kind, category, source, severity, title, summary, status, decision_mode,
			decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
			metadata_json, created_at, updated_at, resolved_at, resolved_by, resolution, resolution_reason
		FROM attention_items
	`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list attention_items: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var items []domain.AttentionItem
	for rows.Next() {
		it, scanErr := scanAttentionItem(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan attention_item: %w", scanErr)
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return domain.RankAttentionItems(items), nil
}

// ReconcileBacklogItems synchronizes projected backlog items for project into
// attention_items, preserving created_at on existing pending rows and resolving
// stale pending backlog rows without touching runtime items.
func (s *Store) ReconcileBacklogItems(ctx context.Context, project string, items []domain.AttentionItem) (ReconcileResult, error) {
	if err := s.checkOpen(); err != nil {
		return ReconcileResult{}, err
	}
	proj := strings.TrimSpace(project)
	nowEpoch := timeToEpoch(s.now())

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ReconcileResult{}, fmt.Errorf("begin reconcile backlog items: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	type prevRow struct {
		status    string
		createdAt float64
	}
	existing := make(map[string]prevRow)
	rows, err := tx.QueryContext(
		ctx,
		s.rebind("SELECT id, status, created_at FROM attention_items WHERE category = 'backlog' AND project = ?"),
		proj,
	)
	if err != nil {
		return ReconcileResult{}, fmt.Errorf("query existing backlog items: %w", err)
	}
	for rows.Next() {
		var id string
		var pr prevRow
		if scanErr := rows.Scan(&id, &pr.status, &pr.createdAt); scanErr != nil {
			_ = rows.Close()
			return ReconcileResult{}, fmt.Errorf("scan existing backlog item: %w", scanErr)
		}
		existing[id] = pr
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return ReconcileResult{}, err
	}
	_ = rows.Close()

	activeIDs := make(map[string]struct{}, len(items))
	var res ReconcileResult
	for _, it := range items {
		iid := strings.TrimSpace(it.ID)
		if iid == "" {
			return ReconcileResult{}, domain.NewError(domain.ErrCodeValidation, "backlog item id is required")
		}
		kind := domain.AttentionKind(strings.ToLower(strings.TrimSpace(string(it.Kind))))
		if !domain.IsBacklogAttentionKind(kind) {
			return ReconcileResult{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("unsupported backlog item kind %q", it.Kind))
		}
		mode := it.DecisionMode
		if mode == "" {
			mode = domain.DecisionModeInformational
		}
		if !domain.IsValidDecisionMode(mode) {
			return ReconcileResult{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid decision_mode %q", mode))
		}
		activeIDs[iid] = struct{}{}
		sev := domain.NormalizeSeverity(string(it.Severity))
		title := collapseWhitespace(it.Title)
		gid := strings.TrimSpace(it.GateID)
		if gid == "" {
			gid = iid
		}
		dedup := strings.TrimSpace(it.DedupKey)
		if dedup == "" {
			dedup = iid
		}
		src := strings.TrimSpace(it.Source)
		if src == "" {
			src = "openspec"
		}

		if prev, ok := existing[iid]; !ok {
			if _, execErr := tx.ExecContext(
				ctx,
				s.rebind(`
					INSERT INTO attention_items (
						id, kind, category, source, severity, title, summary, status, decision_mode,
						decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
						metadata_json, created_at, updated_at
					) VALUES (?, ?, 'backlog', ?, ?, ?, ?, 'pending', ?, ?, '', ?, ?, '', ?, ?, ?, ?, ?)
				`),
				iid, string(kind), src, string(sev), title, strings.TrimSpace(it.Summary),
				string(mode), strings.TrimSpace(it.DecisionCommand), gid, proj,
				strings.TrimSpace(it.URL), dedup, marshalJSONObj(it.Metadata), nowEpoch, nowEpoch,
			); execErr != nil {
				return ReconcileResult{}, fmt.Errorf("insert backlog item %q: %w", iid, execErr)
			}
		} else {
			createdAt := nowEpoch
			if prev.status == string(domain.AttentionStatusPending) {
				createdAt = prev.createdAt
			}
			if _, execErr := tx.ExecContext(
				ctx,
				s.rebind(`
					UPDATE attention_items
					SET kind = ?, source = ?, severity = ?, title = ?, summary = ?,
						status = 'pending', decision_mode = ?, decision_command = ?, gate_id = ?,
						url = ?, dedup_key = ?, metadata_json = ?, created_at = ?, updated_at = ?,
						resolved_at = NULL, resolved_by = '', resolution = '', resolution_reason = ''
					WHERE id = ?
				`),
				string(kind), src, string(sev), title, strings.TrimSpace(it.Summary),
				string(mode), strings.TrimSpace(it.DecisionCommand), gid,
				strings.TrimSpace(it.URL), dedup, marshalJSONObj(it.Metadata),
				createdAt, nowEpoch, iid,
			); execErr != nil {
				return ReconcileResult{}, fmt.Errorf("update backlog item %q: %w", iid, execErr)
			}
		}
		res.Upserted++
	}

	for prevID, prev := range existing {
		if _, stillActive := activeIDs[prevID]; !stillActive && prev.status == string(domain.AttentionStatusPending) {
			if _, execErr := tx.ExecContext(
				ctx,
				s.rebind(`
					UPDATE attention_items
					SET status = 'resolved', updated_at = ?, resolved_at = ?,
						resolved_by = 'openspec', resolution = 'reconciled',
						resolution_reason = 'no longer pending in live backlog projection'
					WHERE id = ?
				`),
				nowEpoch, nowEpoch, prevID,
			); execErr != nil {
				return ReconcileResult{}, fmt.Errorf("resolve stale backlog item %q: %w", prevID, execErr)
			}
			res.Resolved++
		}
	}

	if err := tx.Commit(); err != nil {
		return ReconcileResult{}, fmt.Errorf("commit reconcile backlog items: %w", err)
	}
	return res, nil
}

// ResolveGate enforces fail-closed approver RBAC authorization, records both
// ao_gate_audit and canonical append-only approval_audit rows, and resolves
// the pending attention item inside a single transaction.
func (s *Store) ResolveGate(
	ctx context.Context,
	gateID string,
	principal domain.Principal,
	decision domain.ApprovalDecision,
	reason, comment string,
) (GateResolution, error) {
	if err := s.checkOpen(); err != nil {
		return GateResolution{}, err
	}
	if decision != domain.DecisionApprove && decision != domain.DecisionReject {
		return GateResolution{}, domain.NewError(domain.ErrCodeValidation, "gate decision must be 'approve' or 'reject'")
	}
	now := s.now()
	auditRec, err := domain.NewApprovalRecord(principal, domain.DecisionRequest{
		GateID:   strings.TrimSpace(gateID),
		Decision: decision,
		Reason:   reason,
	}, now)
	if err != nil {
		return GateResolution{}, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return GateResolution{}, fmt.Errorf("begin resolve gate: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	item, err := s.getAttentionItemTx(ctx, tx, gateID)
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
	if err := tx.QueryRowContext(
		ctx,
		s.rebind(`
			INSERT INTO ao_gate_audit (gate_id, decision, actor_key, actor_name, reason, comment, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			RETURNING id
		`),
		item.GateID, string(decision), auditRec.PrincipalKey, auditRec.PrincipalName,
		strings.TrimSpace(reason), strings.TrimSpace(comment), nowEpoch,
	).Scan(&gateAuditID); err != nil {
		return GateResolution{}, fmt.Errorf("insert ao_gate_audit: %w", err)
	}

	auditRec.GateID = item.GateID
	approvalAuditID, err := s.insertApprovalAuditTx(ctx, tx, auditRec)
	if err != nil {
		return GateResolution{}, err
	}
	auditRec.ID = approvalAuditID

	newStatus := domain.AttentionStatusApproved
	if decision == domain.DecisionReject {
		newStatus = domain.AttentionStatusRejected
	}
	resolvedBy := auditRec.PrincipalName
	if resolvedBy == "" {
		resolvedBy = auditRec.PrincipalKey
	}
	if _, err := tx.ExecContext(
		ctx,
		s.rebind(`
			UPDATE attention_items
			SET status = ?, updated_at = ?, resolved_at = ?, resolved_by = ?, resolution = ?, resolution_reason = ?
			WHERE id = ?
		`),
		string(newStatus), nowEpoch, nowEpoch, resolvedBy, string(decision), strings.TrimSpace(reason), item.ID,
	); err != nil {
		return GateResolution{}, fmt.Errorf("update attention_item %q: %w", item.ID, err)
	}

	updated, err := s.getAttentionItemTx(ctx, tx, item.ID)
	if err != nil {
		return GateResolution{}, err
	}
	if err := tx.Commit(); err != nil {
		return GateResolution{}, fmt.Errorf("commit resolve gate: %w", err)
	}
	return GateResolution{
		GateAuditID:     gateAuditID,
		ApprovalAuditID: approvalAuditID,
		GateID:          item.GateID,
		ItemID:          item.ID,
		Decision:        decision,
		Item:            updated,
		Approval:        auditRec,
	}, nil
}

// ListGateAudits returns all ao_gate_audit entries for gateID ordered by id ASC.
func (s *Store) ListGateAudits(ctx context.Context, gateID string) ([]domain.GateAudit, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(
		ctx,
		s.rebind("SELECT id, gate_id, decision, actor_key, actor_name, reason, comment, created_at FROM ao_gate_audit WHERE gate_id = ? ORDER BY id ASC"),
		strings.TrimSpace(gateID),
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

func scanAttentionItem(sc scanner) (domain.AttentionItem, error) {
	var it domain.AttentionItem
	var kind, cat, sev, status, mode, metaRaw string
	var createdEpoch, updatedEpoch float64
	var resolvedEpoch sql.NullFloat64
	err := sc.Scan(
		&it.ID, &kind, &cat, &it.Source, &sev, &it.Title, &it.Summary, &status, &mode,
		&it.DecisionCommand, &it.WorkstreamID, &it.GateID, &it.Project, &it.Environment,
		&it.URL, &it.DedupKey, &metaRaw, &createdEpoch, &updatedEpoch, &resolvedEpoch,
		&it.ResolvedBy, &it.Resolution, &it.ResolutionReason,
	)
	if err != nil {
		return domain.AttentionItem{}, err
	}
	it.Kind = domain.AttentionKind(kind)
	it.Category = domain.AttentionCategory(cat)
	it.Severity = domain.AttentionSeverity(sev)
	it.Status = domain.AttentionStatus(status)
	it.DecisionMode = domain.DecisionMode(mode)
	it.Metadata = unmarshalJSONObj(metaRaw)
	it.CreatedAt = epochToTime(createdEpoch)
	it.UpdatedAt = epochToTime(updatedEpoch)
	it.ResolvedAt = nullFloatToTimePtr(resolvedEpoch)
	return it, nil
}

// ---------------------------------------------------------------------------
// Workstreams
// ---------------------------------------------------------------------------

// UpsertWorkstream creates or updates a live runtime workstream record.
func (s *Store) UpsertWorkstream(ctx context.Context, ws domain.Workstream) (domain.Workstream, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Workstream{}, err
	}
	wid := strings.TrimSpace(ws.ID)
	if wid == "" {
		return domain.Workstream{}, domain.NewError(domain.ErrCodeValidation, "workstream id is required")
	}
	status := ws.Status
	if status == "" {
		status = domain.WorkstreamStatusRunning
	}
	if !domain.IsValidWorkstreamStatus(status) {
		return domain.Workstream{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid workstream status %q", status))
	}
	kind := strings.TrimSpace(ws.Kind)
	if kind == "" {
		kind = "engineering"
	}

	now := s.now()
	nowEpoch := timeToEpoch(now)
	var completedAt any
	if domain.IsTerminalWorkstreamStatus(status) {
		completedAt = nowEpoch
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Workstream{}, fmt.Errorf("begin upsert workstream: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	existing, err := s.getWorkstreamTx(ctx, tx, wid)
	switch {
	case domain.IsCode(err, domain.ErrCodeNotFound):
		if _, execErr := tx.ExecContext(
			ctx,
			s.rebind(`
				INSERT INTO workstreams (
					id, project, plan_key, kind, status, repository, branch, pr_ref,
					worker_host, session_id, metadata_json, created_at, updated_at, completed_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`),
			wid, strings.TrimSpace(ws.Project), strings.ToLower(strings.TrimSpace(ws.PlanKey)),
			kind, string(status), strings.TrimSpace(ws.Repository), strings.TrimSpace(ws.Branch),
			strings.TrimSpace(ws.PRRef), strings.TrimSpace(ws.WorkerHost), strings.TrimSpace(ws.SessionID),
			marshalJSONObj(ws.Metadata), nowEpoch, nowEpoch, completedAt,
		); execErr != nil {
			return domain.Workstream{}, fmt.Errorf("insert workstream %q: %w", wid, execErr)
		}
	case err != nil:
		return domain.Workstream{}, err
	default:
		project := firstNonEmptyStr(strings.TrimSpace(ws.Project), existing.Project)
		planKey := firstNonEmptyStr(strings.ToLower(strings.TrimSpace(ws.PlanKey)), existing.PlanKey)
		wsKind := firstNonEmptyStr(strings.TrimSpace(ws.Kind), existing.Kind)
		repo := firstNonEmptyStr(strings.TrimSpace(ws.Repository), existing.Repository)
		branch := firstNonEmptyStr(strings.TrimSpace(ws.Branch), existing.Branch)
		prRef := firstNonEmptyStr(strings.TrimSpace(ws.PRRef), existing.PRRef)
		workerHost := firstNonEmptyStr(strings.TrimSpace(ws.WorkerHost), existing.WorkerHost)
		sessionID := firstNonEmptyStr(strings.TrimSpace(ws.SessionID), existing.SessionID)
		meta := existing.Metadata
		if ws.Metadata != nil {
			meta = ws.Metadata
		}
		if _, execErr := tx.ExecContext(
			ctx,
			s.rebind(`
				UPDATE workstreams
				SET project = ?, plan_key = ?, kind = ?, status = ?, repository = ?, branch = ?,
					pr_ref = ?, worker_host = ?, session_id = ?, metadata_json = ?,
					updated_at = ?, completed_at = COALESCE(?, completed_at)
				WHERE id = ?
			`),
			project, planKey, wsKind, string(status), repo, branch, prRef, workerHost, sessionID,
			marshalJSONObj(meta), nowEpoch, completedAt, wid,
		); execErr != nil {
			return domain.Workstream{}, fmt.Errorf("update workstream %q: %w", wid, execErr)
		}
	}

	updated, err := s.getWorkstreamTx(ctx, tx, wid)
	if err != nil {
		return domain.Workstream{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.Workstream{}, fmt.Errorf("commit upsert workstream: %w", err)
	}
	return updated, nil
}

// GetWorkstream fetches a workstream by ID.
func (s *Store) GetWorkstream(ctx context.Context, id string) (domain.Workstream, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Workstream{}, err
	}
	return s.getWorkstreamTx(ctx, s.db, id)
}

func (s *Store) getWorkstreamTx(ctx context.Context, q queryable, id string) (domain.Workstream, error) {
	row := q.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT id, project, plan_key, kind, status, repository, branch, pr_ref,
				worker_host, session_id, metadata_json, created_at, updated_at, completed_at
			FROM workstreams WHERE id = ?
		`),
		strings.TrimSpace(id),
	)
	ws, err := scanWorkstream(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Workstream{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("workstream %q not found", id))
	}
	return ws, err
}

// ListWorkstreams returns workstreams matching filter ordered by updated_at DESC.
func (s *Store) ListWorkstreams(ctx context.Context, filter WorkstreamFilter) ([]domain.Workstream, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
	if p := strings.TrimSpace(filter.Project); p != "" {
		clauses = append(clauses, "project = ?")
		args = append(args, p)
	}
	if pk := strings.ToLower(strings.TrimSpace(filter.PlanKey)); pk != "" {
		clauses = append(clauses, "plan_key = ?")
		args = append(args, pk)
	}
	if filter.Status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, string(filter.Status))
	}
	if k := strings.ToLower(strings.TrimSpace(filter.Kind)); k != "" {
		clauses = append(clauses, "kind = ?")
		args = append(args, k)
	}
	query := `
		SELECT id, project, plan_key, kind, status, repository, branch, pr_ref,
			worker_host, session_id, metadata_json, created_at, updated_at, completed_at
		FROM workstreams
	`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY updated_at DESC, id ASC"

	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list workstreams: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.Workstream
	for rows.Next() {
		ws, scanErr := scanWorkstream(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan workstream: %w", scanErr)
		}
		out = append(out, ws)
	}
	return out, rows.Err()
}

func scanWorkstream(sc scanner) (domain.Workstream, error) {
	var ws domain.Workstream
	var status, metaRaw string
	var createdEpoch, updatedEpoch float64
	var completedEpoch sql.NullFloat64
	err := sc.Scan(
		&ws.ID, &ws.Project, &ws.PlanKey, &ws.Kind, &status, &ws.Repository, &ws.Branch,
		&ws.PRRef, &ws.WorkerHost, &ws.SessionID, &metaRaw, &createdEpoch, &updatedEpoch, &completedEpoch,
	)
	if err != nil {
		return domain.Workstream{}, err
	}
	ws.Status = domain.WorkstreamStatus(status)
	ws.Metadata = unmarshalJSONObj(metaRaw)
	ws.CreatedAt = epochToTime(createdEpoch)
	ws.UpdatedAt = epochToTime(updatedEpoch)
	ws.CompletedAt = nullFloatToTimePtr(completedEpoch)
	return ws, nil
}

// ---------------------------------------------------------------------------
// Operator Goals
// ---------------------------------------------------------------------------

// AddGoal inserts a new operator goal into ao_goals.
func (s *Store) AddGoal(ctx context.Context, goal domain.Goal) (domain.Goal, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Goal{}, err
	}
	title := collapseWhitespace(goal.Title)
	if title == "" {
		return domain.Goal{}, domain.NewError(domain.ErrCodeValidation, "goal title is required")
	}
	priority := goal.Priority
	if priority == 0 && goal.ID == "" {
		priority = 50
	}
	if priority < 0 || priority > 1000 {
		return domain.Goal{}, domain.NewError(domain.ErrCodeValidation, "priority must be between 0 and 1000")
	}
	gid := strings.TrimSpace(goal.ID)
	if gid == "" {
		gid = "goal-" + randomHex(4)
	}
	var exists string
	err := s.db.QueryRowContext(ctx, s.rebind("SELECT id FROM ao_goals WHERE id = ?"), gid).Scan(&exists)
	if err == nil {
		return domain.Goal{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("goal %q already exists", gid))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.Goal{}, fmt.Errorf("check goal %q: %w", gid, err)
	}

	var cleanTags []string
	for _, t := range goal.Tags {
		if ct := strings.TrimSpace(t); ct != "" {
			cleanTags = append(cleanTags, ct)
		}
	}
	nowEpoch := timeToEpoch(s.now())
	if _, err := s.db.ExecContext(
		ctx,
		s.rebind(`
			INSERT INTO ao_goals
				(id, title, description, status, priority, project, tags_json, created_by, created_at, updated_at, status_reason)
			VALUES (?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, '')
		`),
		gid, title, strings.TrimSpace(goal.Description), priority, strings.TrimSpace(goal.Project),
		marshalJSONSlice(cleanTags), strings.TrimSpace(goal.CreatedBy), nowEpoch, nowEpoch,
	); err != nil {
		return domain.Goal{}, fmt.Errorf("insert ao_goal %q: %w", gid, err)
	}
	return s.GetGoal(ctx, gid)
}

// GetGoal retrieves an operator goal by ID.
func (s *Store) GetGoal(ctx context.Context, goalID string) (domain.Goal, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Goal{}, err
	}
	row := s.db.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT id, title, description, status, priority, project, tags_json, created_by, created_at, updated_at, status_reason
			FROM ao_goals WHERE id = ?
		`),
		strings.TrimSpace(goalID),
	)
	g, err := scanGoal(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Goal{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("goal %q not found", goalID))
	}
	return g, err
}

// ListGoals returns operator goals ordered by priority ASC, created_at ASC, id ASC.
func (s *Store) ListGoals(ctx context.Context, filter GoalFilter) ([]domain.Goal, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
	if filter.Status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, string(filter.Status))
	}
	if p := strings.TrimSpace(filter.Project); p != "" {
		clauses = append(clauses, "project = ?")
		args = append(args, p)
	}
	query := "SELECT id, title, description, status, priority, project, tags_json, created_by, created_at, updated_at, status_reason FROM ao_goals"
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY priority ASC, created_at ASC, id ASC"

	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list ao_goals: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.Goal
	for rows.Next() {
		g, scanErr := scanGoal(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan ao_goal: %w", scanErr)
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// SetGoalStatus updates an existing goal's status and reason.
func (s *Store) SetGoalStatus(ctx context.Context, goalID string, status domain.GoalStatus, reason string) (domain.Goal, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Goal{}, err
	}
	if !domain.IsValidGoalStatus(status) {
		return domain.Goal{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid goal status %q", status))
	}
	if _, err := s.GetGoal(ctx, goalID); err != nil {
		return domain.Goal{}, err
	}
	if _, err := s.db.ExecContext(
		ctx,
		s.rebind("UPDATE ao_goals SET status = ?, status_reason = ?, updated_at = ? WHERE id = ?"),
		string(status), strings.TrimSpace(reason), timeToEpoch(s.now()), strings.TrimSpace(goalID),
	); err != nil {
		return domain.Goal{}, fmt.Errorf("update goal status %q: %w", goalID, err)
	}
	return s.GetGoal(ctx, goalID)
}

// ReprioritizeGoal updates an existing goal's priority (0..1000).
func (s *Store) ReprioritizeGoal(ctx context.Context, goalID string, priority int, reason string) (domain.Goal, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Goal{}, err
	}
	if priority < 0 || priority > 1000 {
		return domain.Goal{}, domain.NewError(domain.ErrCodeValidation, "priority must be between 0 and 1000")
	}
	if _, err := s.GetGoal(ctx, goalID); err != nil {
		return domain.Goal{}, err
	}
	if _, err := s.db.ExecContext(
		ctx,
		s.rebind("UPDATE ao_goals SET priority = ?, status_reason = COALESCE(NULLIF(?, ''), status_reason), updated_at = ? WHERE id = ?"),
		priority, strings.TrimSpace(reason), timeToEpoch(s.now()), strings.TrimSpace(goalID),
	); err != nil {
		return domain.Goal{}, fmt.Errorf("reprioritize goal %q: %w", goalID, err)
	}
	return s.GetGoal(ctx, goalID)
}

func scanGoal(sc scanner) (domain.Goal, error) {
	var g domain.Goal
	var status, tagsRaw string
	var createdEpoch, updatedEpoch float64
	err := sc.Scan(
		&g.ID, &g.Title, &g.Description, &status, &g.Priority, &g.Project,
		&tagsRaw, &g.CreatedBy, &createdEpoch, &updatedEpoch, &g.StatusReason,
	)
	if err != nil {
		return domain.Goal{}, err
	}
	g.Status = domain.GoalStatus(status)
	g.Tags = unmarshalJSONStringSlice(tagsRaw)
	g.CreatedAt = epochToTime(createdEpoch)
	g.UpdatedAt = epochToTime(updatedEpoch)
	return g, nil
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
