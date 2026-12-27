package tenant

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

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
	Project            string
	PlanKey            string
	Status             domain.WorkstreamStatus
	Kind               string
	FlowID             string
	ParentWorkstreamID string
	GoalID             string
	StoryID            string
}

// ExecutionAttemptFilter filters ListExecutionAttempts results.
type ExecutionAttemptFilter struct {
	WorkstreamID string
	StoryID      string
	SessionID    string
	Status       domain.ExecutionAttemptStatus
	Limit        int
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

// GoalFilter filters ListGoals results.
type GoalFilter struct {
	Status  domain.GoalStatus
	Project string
}

// ExecutionRepo is the tenant-scoped repository for deliveries, attention_items,
// workstreams, and ao_goals.
type ExecutionRepo struct {
	repoBase
}

// ---------------------------------------------------------------------------
// Deliveries
// ---------------------------------------------------------------------------

// RecordDelivery idempotently records a merged PR delivery keyed by
// (tenant_id, plan_key, repository, pr_number). Returns (record, created, err).
func (r *ExecutionRepo) RecordDelivery(ctx context.Context, d domain.Delivery) (domain.Delivery, bool, error) {
	tid, err := r.requireTenant()
	if err != nil {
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
	nowEpoch := timeToEpoch(r.now())

	metaJSON, err := marshalJSONObj(d.Metadata)
	if err != nil {
		return domain.Delivery{}, false, err
	}
	res, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO deliveries (
				tenant_id, project, plan_key, change_name, story_id, forge_kind, repository, pr_number, pr_ref,
				pr_url, pr_title, head_branch, merge_commit_sha, attribution, source, delivery_id,
				merged_at, recorded_at, metadata_json
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (tenant_id, plan_key, repository, pr_number) DO NOTHING
		`),
		tid, strings.TrimSpace(d.Project), planKey, changeName, storyID, string(forgeKind), repo, d.PRNumber, prRef,
		strings.TrimSpace(d.PRURL), strings.TrimSpace(d.PRTitle), strings.TrimSpace(d.HeadBranch),
		strings.TrimSpace(d.MergeCommitSHA), string(d.Attribution), string(d.Source),
		strings.TrimSpace(d.DeliveryID), strings.TrimSpace(d.MergedAt), nowEpoch, metaJSON,
	)
	if err != nil {
		return domain.Delivery{}, false, fmt.Errorf("record delivery: %w", err)
	}
	affected, _ := res.RowsAffected()

	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, project, plan_key, change_name, story_id, forge_kind, repository, pr_number, pr_ref,
				pr_url, pr_title, head_branch, merge_commit_sha, attribution, source, delivery_id,
				merged_at, recorded_at, metadata_json
			FROM deliveries WHERE tenant_id = ? AND plan_key = ? AND repository = ? AND pr_number = ?
		`),
		tid, planKey, repo, d.PRNumber,
	)
	rec, err := scanDelivery(row)
	if err != nil {
		return domain.Delivery{}, false, fmt.Errorf("fetch recorded delivery: %w", err)
	}
	return rec, affected > 0, nil
}

// ListDeliveries lists tenant-scoped merged PR deliveries ordered by recorded_at DESC.
func (r *ExecutionRepo) ListDeliveries(ctx context.Context, filter DeliveryFilter) ([]domain.Delivery, error) {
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
	if c := strings.ToLower(strings.TrimSpace(filter.ChangeName)); c != "" {
		clauses = append(clauses, "change_name = ?")
		args = append(args, c)
	}
	if pk := strings.ToLower(strings.TrimSpace(filter.PlanKey)); pk != "" {
		clauses = append(clauses, "plan_key = ?")
		args = append(args, pk)
	}
	if repo := strings.TrimSpace(filter.Repository); repo != "" {
		clauses = append(clauses, "repository = ?")
		args = append(args, repo)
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
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY recorded_at DESC, id DESC LIMIT ?`
	args = append(args, limit)

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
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

// DeliveredPlanKeys returns the distinct set of plan_keys recorded as delivered
// within the bound tenant.
func (r *ExecutionRepo) DeliveredPlanKeys(ctx context.Context, project string) (map[string]struct{}, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	var rows *sql.Rows
	if p := strings.TrimSpace(project); p != "" {
		rows, err = r.dbtx.QueryContext(
			ctx,
			r.rebind("SELECT DISTINCT plan_key FROM deliveries WHERE tenant_id = ? AND (project = ? OR project = '')"),
			tid, p,
		)
	} else {
		rows, err = r.dbtx.QueryContext(
			ctx,
			r.rebind("SELECT DISTINCT plan_key FROM deliveries WHERE tenant_id = ?"),
			tid,
		)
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

// ---------------------------------------------------------------------------
// Attention items & backlog reconciliation
// ---------------------------------------------------------------------------

// CreateAttentionItem idempotently creates a pending attention item scoped to
// the bound tenant. Returns (item, created, err).
func (r *ExecutionRepo) CreateAttentionItem(ctx context.Context, item domain.AttentionItem) (domain.AttentionItem, bool, error) {
	tid, err := r.requireTenant()
	if err != nil {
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
	nowEpoch := timeToEpoch(r.now())

	metaJSON, err := marshalJSONObj(item.Metadata)
	if err != nil {
		return domain.AttentionItem{}, false, err
	}
	res, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO attention_items (
				tenant_id, id, kind, category, source, severity, title, summary, status, decision_mode, decision_command,
				workstream_id, gate_id, project, environment, url, dedup_key, metadata_json, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (tenant_id, id) DO NOTHING
		`),
		tid, iid, string(kind), string(cat), strings.TrimSpace(item.Source), string(sev), title,
		strings.TrimSpace(item.Summary), string(mode), strings.TrimSpace(item.DecisionCommand),
		item.WorkstreamID.Normalized().String(), gid, strings.TrimSpace(item.Project),
		strings.TrimSpace(item.Environment), strings.TrimSpace(item.URL),
		strings.TrimSpace(item.DedupKey), metaJSON, nowEpoch, nowEpoch,
	)
	if err != nil {
		return domain.AttentionItem{}, false, fmt.Errorf("insert attention_item %q: %w", iid, err)
	}
	affected, _ := res.RowsAffected()

	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, kind, category, source, severity, title, summary, status, decision_mode,
				decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
				metadata_json, created_at, updated_at, resolved_at, resolved_by, resolution, resolution_reason
			FROM attention_items WHERE tenant_id = ? AND id = ?
		`),
		tid, iid,
	)
	stored, err := scanAttentionItem(row)
	if err != nil {
		return domain.AttentionItem{}, false, fmt.Errorf("fetch attention_item %q: %w", iid, err)
	}
	return stored, affected > 0, nil
}

// GetAttentionItem fetches a tenant-scoped attention item by id or gate_id.
func (r *ExecutionRepo) GetAttentionItem(ctx context.Context, itemOrGateID string) (domain.AttentionItem, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.AttentionItem{}, err
	}
	return getAttentionItemByKey(ctx, r.repoBase, tid, itemOrGateID)
}

func getAttentionItemByKey(ctx context.Context, b repoBase, tid, itemOrGateID string) (domain.AttentionItem, error) {
	key := strings.TrimSpace(itemOrGateID)
	row := b.dbtx.QueryRowContext(
		ctx,
		b.rebind(`
			SELECT id, kind, category, source, severity, title, summary, status, decision_mode,
				decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
				metadata_json, created_at, updated_at, resolved_at, resolved_by, resolution, resolution_reason
			FROM attention_items WHERE tenant_id = ? AND (gate_id = ? OR id = ?) LIMIT 1
		`),
		tid, key, key,
	)
	it, err := scanAttentionItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.AttentionItem{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("attention item %q not found", itemOrGateID))
	}
	return it, err
}

// ListAttentionItems lists tenant-scoped attention items filtered by filter and
// ranked deterministically via domain.RankAttentionItems.
func (r *ExecutionRepo) ListAttentionItems(ctx context.Context, filter AttentionFilter) ([]domain.AttentionItem, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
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
		WHERE ` + strings.Join(clauses, " AND ")

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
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
// attention_items within the bound tenant, preserving created_at on existing
// pending rows and resolving stale pending backlog rows without touching
// runtime items.
func (r *ExecutionRepo) ReconcileBacklogItems(ctx context.Context, project string, items []domain.AttentionItem) (ReconcileResult, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return ReconcileResult{}, err
	}
	proj := strings.TrimSpace(project)
	nowEpoch := timeToEpoch(r.now())

	type prevRow struct {
		status    string
		createdAt float64
	}
	existing := make(map[string]prevRow)
	rows, err := r.dbtx.QueryContext(
		ctx,
		r.rebind("SELECT id, status, created_at FROM attention_items WHERE tenant_id = ? AND category = 'backlog' AND project = ?"),
		tid, proj,
	)
	if err != nil {
		return ReconcileResult{}, fmt.Errorf("query existing backlog items: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id string
		var pr prevRow
		if scanErr := rows.Scan(&id, &pr.status, &pr.createdAt); scanErr != nil {
			return ReconcileResult{}, fmt.Errorf("scan existing backlog item: %w", scanErr)
		}
		existing[id] = pr
	}
	if err := rows.Err(); err != nil {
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

		metaJSON, mErr := marshalJSONObj(it.Metadata)
		if mErr != nil {
			return ReconcileResult{}, mErr
		}
		if prev, ok := existing[iid]; !ok {
			if _, execErr := r.dbtx.ExecContext(
				ctx,
				r.rebind(`
					INSERT INTO attention_items (
						tenant_id, id, kind, category, source, severity, title, summary, status, decision_mode,
						decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
						metadata_json, created_at, updated_at
					) VALUES (?, ?, ?, 'backlog', ?, ?, ?, ?, 'pending', ?, ?, '', ?, ?, '', ?, ?, ?, ?, ?)
				`),
				tid, iid, string(kind), src, string(sev), title, strings.TrimSpace(it.Summary),
				string(mode), strings.TrimSpace(it.DecisionCommand), gid, proj,
				strings.TrimSpace(it.URL), dedup, metaJSON, nowEpoch, nowEpoch,
			); execErr != nil {
				return ReconcileResult{}, fmt.Errorf("insert backlog item %q: %w", iid, execErr)
			}
		} else {
			createdAt := nowEpoch
			if prev.status == string(domain.AttentionStatusPending) {
				createdAt = prev.createdAt
			}
			if _, execErr := r.dbtx.ExecContext(
				ctx,
				r.rebind(`
					UPDATE attention_items
					SET kind = ?, source = ?, severity = ?, title = ?, summary = ?,
						status = 'pending', decision_mode = ?, decision_command = ?, gate_id = ?,
						url = ?, dedup_key = ?, metadata_json = ?, created_at = ?, updated_at = ?,
						resolved_at = NULL, resolved_by = '', resolution = '', resolution_reason = ''
					WHERE tenant_id = ? AND id = ?
				`),
				string(kind), src, string(sev), title, strings.TrimSpace(it.Summary),
				string(mode), strings.TrimSpace(it.DecisionCommand), gid,
				strings.TrimSpace(it.URL), dedup, metaJSON,
				createdAt, nowEpoch, tid, iid,
			); execErr != nil {
				return ReconcileResult{}, fmt.Errorf("update backlog item %q: %w", iid, execErr)
			}
		}
		res.Upserted++
	}

	for prevID, prev := range existing {
		if _, stillActive := activeIDs[prevID]; !stillActive && prev.status == string(domain.AttentionStatusPending) {
			if _, execErr := r.dbtx.ExecContext(
				ctx,
				r.rebind(`
					UPDATE attention_items
					SET status = 'resolved', updated_at = ?, resolved_at = ?,
						resolved_by = 'openspec', resolution = 'reconciled',
						resolution_reason = 'no longer pending in live backlog projection'
					WHERE tenant_id = ? AND id = ?
				`),
				nowEpoch, nowEpoch, tid, prevID,
			); execErr != nil {
				return ReconcileResult{}, fmt.Errorf("resolve stale backlog item %q: %w", prevID, execErr)
			}
			res.Resolved++
		}
	}

	return res, nil
}

// ---------------------------------------------------------------------------
// Workstreams
// ---------------------------------------------------------------------------

// UpsertWorkstream creates or updates a tenant-scoped runtime workstream record.
func (r *ExecutionRepo) UpsertWorkstream(ctx context.Context, ws domain.Workstream) (domain.Workstream, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Workstream{}, err
	}
	wid := ws.ID.Normalized().String()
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

	nowEpoch := timeToEpoch(r.now())
	var completedAt any
	if domain.IsTerminalWorkstreamStatus(status) {
		completedAt = nowEpoch
	}

	existing, err := r.GetWorkstream(ctx, wid)
	switch {
	case domain.IsCode(err, domain.ErrCodeNotFound):
		metaJSON, mErr := marshalJSONObj(ws.Metadata)
		if mErr != nil {
			return domain.Workstream{}, mErr
		}
		if _, execErr := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				INSERT INTO workstreams (
					tenant_id, id, project, plan_key, kind, status, repository, branch, pr_ref,
					worker_host, session_id, flow_id, parent_workstream_id, current_stage,
					goal_id, story_id, metadata_json, created_at, updated_at, completed_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`),
			tid, wid, strings.TrimSpace(ws.Project), strings.ToLower(strings.TrimSpace(ws.PlanKey)),
			kind, string(status), strings.TrimSpace(ws.Repository), strings.TrimSpace(ws.Branch),
			strings.TrimSpace(ws.PRRef), strings.TrimSpace(ws.WorkerHost), ws.SessionID.Normalized().String(),
			ws.FlowID.Normalized().String(), ws.ParentWorkstreamID.Normalized().String(), strings.TrimSpace(ws.CurrentStage),
			strings.TrimSpace(ws.GoalID), ws.StoryID.Normalized().String(),
			metaJSON, nowEpoch, nowEpoch, completedAt,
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
		sessionID := firstNonEmptyStr(ws.SessionID.Normalized().String(), existing.SessionID.String())
		flowID := firstNonEmptyStr(ws.FlowID.Normalized().String(), existing.FlowID.String())
		parentWSID := firstNonEmptyStr(ws.ParentWorkstreamID.Normalized().String(), existing.ParentWorkstreamID.String())
		currentStage := firstNonEmptyStr(strings.TrimSpace(ws.CurrentStage), existing.CurrentStage)
		goalID := firstNonEmptyStr(strings.TrimSpace(ws.GoalID), existing.GoalID)
		storyID := firstNonEmptyStr(ws.StoryID.Normalized().String(), existing.StoryID.String())
		meta := existing.Metadata
		if ws.Metadata != nil {
			meta = ws.Metadata
		}
		metaJSON, mErr := marshalJSONObj(meta)
		if mErr != nil {
			return domain.Workstream{}, mErr
		}
		if _, execErr := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				UPDATE workstreams
				SET project = ?, plan_key = ?, kind = ?, status = ?, repository = ?, branch = ?,
					pr_ref = ?, worker_host = ?, session_id = ?, flow_id = ?,
					parent_workstream_id = ?, current_stage = ?, goal_id = ?, story_id = ?,
					metadata_json = ?, updated_at = ?, completed_at = COALESCE(?, completed_at)
				WHERE tenant_id = ? AND id = ?
			`),
			project, planKey, wsKind, string(status), repo, branch, prRef, workerHost, sessionID,
			flowID, parentWSID, currentStage, goalID, storyID,
			metaJSON, nowEpoch, completedAt, tid, wid,
		); execErr != nil {
			return domain.Workstream{}, fmt.Errorf("update workstream %q: %w", wid, execErr)
		}
	}

	return r.GetWorkstream(ctx, wid)
}

// GetWorkstream fetches a workstream by ID within the bound tenant.
func (r *ExecutionRepo) GetWorkstream(ctx context.Context, id string) (domain.Workstream, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Workstream{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, project, plan_key, kind, status, repository, branch, pr_ref,
				worker_host, session_id, flow_id, parent_workstream_id, current_stage,
				goal_id, story_id, metadata_json, created_at, updated_at, completed_at
			FROM workstreams WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	ws, err := scanWorkstream(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Workstream{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("workstream %q not found", id))
	}
	return ws, err
}

// ListWorkstreams returns tenant-scoped workstreams matching filter ordered by
// updated_at DESC.
func (r *ExecutionRepo) ListWorkstreams(ctx context.Context, filter WorkstreamFilter) ([]domain.Workstream, error) {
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
	if fid := strings.TrimSpace(filter.FlowID); fid != "" {
		clauses = append(clauses, "flow_id = ?")
		args = append(args, fid)
	}
	if pws := strings.TrimSpace(filter.ParentWorkstreamID); pws != "" {
		clauses = append(clauses, "parent_workstream_id = ?")
		args = append(args, pws)
	}
	if gid := strings.TrimSpace(filter.GoalID); gid != "" {
		clauses = append(clauses, "goal_id = ?")
		args = append(args, gid)
	}
	if sid := strings.TrimSpace(filter.StoryID); sid != "" {
		clauses = append(clauses, "story_id = ?")
		args = append(args, sid)
	}
	query := `
		SELECT id, project, plan_key, kind, status, repository, branch, pr_ref,
			worker_host, session_id, flow_id, parent_workstream_id, current_stage,
			goal_id, story_id, metadata_json, created_at, updated_at, completed_at
		FROM workstreams
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY updated_at DESC, id ASC`

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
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

// ---------------------------------------------------------------------------
// Operator Goals
// ---------------------------------------------------------------------------

// CreateGoal inserts a new tenant-scoped operator goal into ao_goals.
func (r *ExecutionRepo) CreateGoal(ctx context.Context, goal domain.Goal) (domain.Goal, error) {
	tid, err := r.requireTenant()
	if err != nil {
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
	err = r.dbtx.QueryRowContext(ctx, r.rebind("SELECT id FROM ao_goals WHERE tenant_id = ? AND id = ?"), tid, gid).Scan(&exists)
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
	tagsJSON, err := marshalJSONSlice(cleanTags)
	if err != nil {
		return domain.Goal{}, err
	}
	nowEpoch := timeToEpoch(r.now())
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO ao_goals
				(tenant_id, id, title, description, status, priority, project, tags_json, created_by, created_at, updated_at, status_reason)
			VALUES (?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, '')
		`),
		tid, gid, title, strings.TrimSpace(goal.Description), priority, strings.TrimSpace(goal.Project),
		tagsJSON, strings.TrimSpace(goal.CreatedBy), nowEpoch, nowEpoch,
	); err != nil {
		return domain.Goal{}, fmt.Errorf("insert ao_goal %q: %w", gid, err)
	}
	return r.GetGoal(ctx, gid)
}

// GetGoal retrieves a tenant-scoped operator goal by ID.
func (r *ExecutionRepo) GetGoal(ctx context.Context, goalID string) (domain.Goal, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Goal{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, title, description, status, priority, project, tags_json, created_by, created_at, updated_at, status_reason
			FROM ao_goals WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(goalID),
	)
	g, err := scanGoal(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Goal{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("goal %q not found", goalID))
	}
	return g, err
}

// ListGoals returns tenant-scoped operator goals ordered by priority ASC,
// created_at ASC, id ASC.
func (r *ExecutionRepo) ListGoals(ctx context.Context, filter GoalFilter) ([]domain.Goal, error) {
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
	if p := strings.TrimSpace(filter.Project); p != "" {
		clauses = append(clauses, "project = ?")
		args = append(args, p)
	}
	query := "SELECT id, title, description, status, priority, project, tags_json, created_by, created_at, updated_at, status_reason FROM ao_goals WHERE " +
		strings.Join(clauses, " AND ") +
		" ORDER BY priority ASC, created_at ASC, id ASC"

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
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

// UpdateGoalStatus updates an existing tenant-scoped goal's status and reason.
func (r *ExecutionRepo) UpdateGoalStatus(ctx context.Context, goalID string, status domain.GoalStatus, reason string) (domain.Goal, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Goal{}, err
	}
	if !domain.IsValidGoalStatus(status) {
		return domain.Goal{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid goal status %q", status))
	}
	if _, err := r.GetGoal(ctx, goalID); err != nil {
		return domain.Goal{}, err
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind("UPDATE ao_goals SET status = ?, status_reason = ?, updated_at = ? WHERE tenant_id = ? AND id = ?"),
		string(status), strings.TrimSpace(reason), timeToEpoch(r.now()), tid, strings.TrimSpace(goalID),
	); err != nil {
		return domain.Goal{}, fmt.Errorf("update goal status %q: %w", goalID, err)
	}
	return r.GetGoal(ctx, goalID)
}

// ReprioritizeGoal updates an existing tenant-scoped goal's priority (0..1000).
func (r *ExecutionRepo) ReprioritizeGoal(ctx context.Context, goalID string, priority int, reason string) (domain.Goal, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Goal{}, err
	}
	if priority < 0 || priority > 1000 {
		return domain.Goal{}, domain.NewError(domain.ErrCodeValidation, "priority must be between 0 and 1000")
	}
	if _, err := r.GetGoal(ctx, goalID); err != nil {
		return domain.Goal{}, err
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind("UPDATE ao_goals SET priority = ?, status_reason = COALESCE(NULLIF(?, ''), status_reason), updated_at = ? WHERE tenant_id = ? AND id = ?"),
		priority, strings.TrimSpace(reason), timeToEpoch(r.now()), tid, strings.TrimSpace(goalID),
	); err != nil {
		return domain.Goal{}, fmt.Errorf("reprioritize goal %q: %w", goalID, err)
	}
	return r.GetGoal(ctx, goalID)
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
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.Delivery{}, fmt.Errorf("decode delivery metadata: %w", err)
	}
	d.ForgeKind = domain.ForgeKind(forgeKind)
	d.Attribution = domain.DeliveryAttribution(attr)
	d.Source = domain.DeliverySource(src)
	d.RecordedAt = epochToTime(recordedEpoch)
	d.Metadata = meta
	return d, nil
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
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.AttentionItem{}, fmt.Errorf("decode attention_item metadata: %w", err)
	}
	it.Kind = domain.AttentionKind(kind)
	it.Category = domain.AttentionCategory(cat)
	it.Severity = domain.AttentionSeverity(sev)
	it.Status = domain.AttentionStatus(status)
	it.DecisionMode = domain.DecisionMode(mode)
	it.Metadata = meta
	it.CreatedAt = epochToTime(createdEpoch)
	it.UpdatedAt = epochToTime(updatedEpoch)
	it.ResolvedAt = nullFloatToTimePtr(resolvedEpoch)
	return it, nil
}

func scanWorkstream(sc scanner) (domain.Workstream, error) {
	var ws domain.Workstream
	var status, metaRaw string
	var createdEpoch, updatedEpoch float64
	var completedEpoch sql.NullFloat64
	err := sc.Scan(
		&ws.ID, &ws.Project, &ws.PlanKey, &ws.Kind, &status, &ws.Repository, &ws.Branch,
		&ws.PRRef, &ws.WorkerHost, &ws.SessionID, &ws.FlowID, &ws.ParentWorkstreamID,
		&ws.CurrentStage, &ws.GoalID, &ws.StoryID, &metaRaw, &createdEpoch, &updatedEpoch, &completedEpoch,
	)
	if err != nil {
		return domain.Workstream{}, err
	}
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.Workstream{}, fmt.Errorf("decode workstream metadata: %w", err)
	}
	ws.Status = domain.WorkstreamStatus(status)
	ws.Metadata = meta
	ws.CreatedAt = epochToTime(createdEpoch)
	ws.UpdatedAt = epochToTime(updatedEpoch)
	ws.CompletedAt = nullFloatToTimePtr(completedEpoch)
	return ws, nil
}

// ---------------------------------------------------------------------------
// Execution Attempts
// ---------------------------------------------------------------------------

// CreateExecutionAttempt records a new tenant-scoped ExecutionAttempt.
func (r *ExecutionRepo) CreateExecutionAttempt(ctx context.Context, att domain.ExecutionAttempt) (domain.ExecutionAttempt, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ExecutionAttempt{}, err
	}
	id := strings.TrimSpace(att.ID)
	if id == "" {
		id = "att-" + randomHex(8)
	}
	status := att.Status
	if status == "" {
		status = domain.ExecutionAttemptQueued
	}
	if !domain.IsValidExecutionAttemptStatus(status) {
		return domain.ExecutionAttempt{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid execution attempt status %q", status))
	}
	attemptNum := att.AttemptNumber
	if attemptNum <= 0 {
		attemptNum = 1
	}
	now := r.now()
	startedAt := att.StartedAt
	if startedAt.IsZero() {
		startedAt = now
	}
	var completedAt any
	if att.CompletedAt != nil && !att.CompletedAt.IsZero() {
		completedAt = timeToEpoch(*att.CompletedAt)
	} else if domain.IsTerminalExecutionAttemptStatus(status) {
		completedAt = timeToEpoch(now)
	}
	metaJSON, err := marshalJSONObj(att.Metadata)
	if err != nil {
		return domain.ExecutionAttempt{}, err
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO execution_attempts (
				tenant_id, id, workstream_id, story_id, session_id, attempt_number,
				workflow_run_id, worker_id, sandbox_runtime, workclass, status,
				error_message, metadata_json, started_at, completed_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		tid, id, att.WorkstreamID.Normalized().String(), att.StoryID.Normalized().String(),
		att.SessionID.Normalized().String(), attemptNum, strings.TrimSpace(att.WorkflowRunID),
		strings.TrimSpace(att.WorkerID), strings.TrimSpace(att.SandboxRuntime),
		strings.TrimSpace(att.WorkClass), string(status), strings.TrimSpace(att.ErrorMessage),
		metaJSON, timeToEpoch(startedAt), completedAt, timeToEpoch(now),
	); err != nil {
		return domain.ExecutionAttempt{}, fmt.Errorf("insert execution_attempt %q: %w", id, err)
	}
	return r.GetExecutionAttempt(ctx, id)
}

// GetExecutionAttempt fetches a tenant-scoped ExecutionAttempt by ID.
func (r *ExecutionRepo) GetExecutionAttempt(ctx context.Context, id string) (domain.ExecutionAttempt, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ExecutionAttempt{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, workstream_id, story_id, session_id, attempt_number, workflow_run_id,
				worker_id, sandbox_runtime, workclass, status, error_message, metadata_json,
				started_at, completed_at, updated_at
			FROM execution_attempts WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	att, err := scanExecutionAttempt(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ExecutionAttempt{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("execution attempt %q not found", id))
	}
	return att, err
}

// UpdateExecutionAttemptStatus updates a tenant-scoped ExecutionAttempt's status,
// optional worker/run metadata, and error message.
func (r *ExecutionRepo) UpdateExecutionAttemptStatus(
	ctx context.Context,
	id string,
	status domain.ExecutionAttemptStatus,
	workerID, errMsg string,
) (domain.ExecutionAttempt, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ExecutionAttempt{}, err
	}
	if !domain.IsValidExecutionAttemptStatus(status) {
		return domain.ExecutionAttempt{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid execution attempt status %q", status))
	}
	existing, err := r.GetExecutionAttempt(ctx, id)
	if err != nil {
		return domain.ExecutionAttempt{}, err
	}
	nowEpoch := timeToEpoch(r.now())
	var completedAt any
	if domain.IsTerminalExecutionAttemptStatus(status) {
		completedAt = nowEpoch
	}
	nextWorker := firstNonEmptyStr(strings.TrimSpace(workerID), existing.WorkerID)
	nextErr := strings.TrimSpace(errMsg)
	if nextErr == "" {
		nextErr = existing.ErrorMessage
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE execution_attempts
			SET status = ?, worker_id = ?, error_message = ?,
				completed_at = COALESCE(?, completed_at), updated_at = ?
			WHERE tenant_id = ? AND id = ?
		`),
		string(status), nextWorker, nextErr, completedAt, nowEpoch, tid, existing.ID,
	); err != nil {
		return domain.ExecutionAttempt{}, fmt.Errorf("update execution_attempt %q: %w", existing.ID, err)
	}
	return r.GetExecutionAttempt(ctx, existing.ID)
}

// ListExecutionAttempts returns tenant-scoped ExecutionAttempts ordered by started_at DESC.
func (r *ExecutionRepo) ListExecutionAttempts(ctx context.Context, filter ExecutionAttemptFilter) ([]domain.ExecutionAttempt, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if ws := strings.TrimSpace(filter.WorkstreamID); ws != "" {
		clauses = append(clauses, "workstream_id = ?")
		args = append(args, ws)
	}
	if st := strings.TrimSpace(filter.StoryID); st != "" {
		clauses = append(clauses, "story_id = ?")
		args = append(args, st)
	}
	if sid := strings.TrimSpace(filter.SessionID); sid != "" {
		clauses = append(clauses, "session_id = ?")
		args = append(args, sid)
	}
	if filter.Status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, string(filter.Status))
	}
	limit := filter.Limit
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	query := `
		SELECT id, workstream_id, story_id, session_id, attempt_number, workflow_run_id,
			worker_id, sandbox_runtime, workclass, status, error_message, metadata_json,
			started_at, completed_at, updated_at
		FROM execution_attempts
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY started_at DESC, id ASC LIMIT ?`
	args = append(args, limit)
	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list execution_attempts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]domain.ExecutionAttempt, 0)
	for rows.Next() {
		att, scanErr := scanExecutionAttempt(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan execution_attempt: %w", scanErr)
		}
		out = append(out, att)
	}
	return out, rows.Err()
}

func scanExecutionAttempt(sc scanner) (domain.ExecutionAttempt, error) {
	var att domain.ExecutionAttempt
	var status, metaRaw string
	var startedEpoch, updatedEpoch float64
	var completedEpoch sql.NullFloat64
	if err := sc.Scan(
		&att.ID, &att.WorkstreamID, &att.StoryID, &att.SessionID, &att.AttemptNumber,
		&att.WorkflowRunID, &att.WorkerID, &att.SandboxRuntime, &att.WorkClass,
		&status, &att.ErrorMessage, &metaRaw, &startedEpoch, &completedEpoch, &updatedEpoch,
	); err != nil {
		return domain.ExecutionAttempt{}, err
	}
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.ExecutionAttempt{}, fmt.Errorf("decode execution_attempt metadata: %w", err)
	}
	att.Status = domain.ExecutionAttemptStatus(status)
	att.Metadata = meta
	att.StartedAt = epochToTime(startedEpoch)
	att.CompletedAt = nullFloatToTimePtr(completedEpoch)
	att.UpdatedAt = epochToTime(updatedEpoch)
	return att, nil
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
	tags, err := unmarshalJSONStringSlice(tagsRaw)
	if err != nil {
		return domain.Goal{}, fmt.Errorf("decode goal tags: %w", err)
	}
	g.Status = domain.GoalStatus(status)
	g.Tags = tags
	g.CreatedAt = epochToTime(createdEpoch)
	g.UpdatedAt = epochToTime(updatedEpoch)
	return g, nil
}
