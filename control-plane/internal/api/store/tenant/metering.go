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

// UsageFilter filters ListUsage and AggregateUsage queries.
type UsageFilter struct {
	WorkstreamID string
	SessionID    string
	Provider     string
	Model        string
	BillingMode  string
	Since        *time.Time
	Until        *time.Time
	Limit        int
}

// UsageAggregate summarizes tenant-scoped LLM/ACP token and USD metering rows.
type UsageAggregate struct {
	RecordCount  int64   `json:"record_count"`
	InputTokens  int64   `json:"input_tokens"`
	OutputTokens int64   `json:"output_tokens"`
	CachedTokens int64   `json:"cached_tokens"`
	TotalTokens  int64   `json:"total_tokens"`
	TotalCostUSD float64 `json:"total_cost_usd"`
}

// QuotaWindowFilter filters ListQuotaWindows queries.
type QuotaWindowFilter struct {
	Scope   string
	ScopeID string
	Period  string
	Limit   int
}

// MeteringRepo is the tenant-scoped repository for append-only UsageRecord
// metering entries and rolling/calendar QuotaWindow caps.
type MeteringRepo struct {
	repoBase
}

// RecordUsage validates and inserts a tenant-scoped UsageRecord.
func (r *MeteringRepo) RecordUsage(ctx context.Context, rec domain.UsageRecord) (domain.UsageRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.UsageRecord{}, err
	}
	if err := rec.Validate(); err != nil {
		return domain.UsageRecord{}, err
	}
	id := strings.TrimSpace(rec.ID)
	if id == "" {
		id = "usg-" + randomHex(8)
	}
	recordedAt := rec.RecordedAt
	if recordedAt.IsZero() {
		recordedAt = r.now()
	}

	var existingID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM usage_records WHERE tenant_id = ? AND id = ?"),
		tid, id,
	).Scan(&existingID)
	if err == nil {
		return domain.UsageRecord{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("usage record %q already exists", id))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.UsageRecord{}, fmt.Errorf("check usage conflict: %w", err)
	}

	metaJSON, err := marshalJSONObj(rec.Metadata)
	if err != nil {
		return domain.UsageRecord{}, err
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO usage_records (
				tenant_id, id, workstream_id, session_id, provider, model,
				billing_mode, input_tokens, output_tokens, cached_tokens,
				cost_usd, recorded_at, metadata_json
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		tid,
		id,
		rec.WorkstreamID.Normalized().String(),
		rec.SessionID.Normalized().String(),
		strings.TrimSpace(rec.Provider),
		strings.TrimSpace(rec.Model),
		strings.ToLower(strings.TrimSpace(rec.BillingMode)),
		rec.InputTokens,
		rec.OutputTokens,
		rec.CachedTokens,
		rec.CostUSD,
		timeToEpoch(recordedAt),
		metaJSON,
	); err != nil {
		return domain.UsageRecord{}, fmt.Errorf("insert usage_record %q: %w", id, err)
	}
	return r.GetUsage(ctx, id)
}

// GetUsage fetches a tenant-scoped UsageRecord by ID.
func (r *MeteringRepo) GetUsage(ctx context.Context, id string) (domain.UsageRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.UsageRecord{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, workstream_id, session_id, provider, model, billing_mode,
				input_tokens, output_tokens, cached_tokens, cost_usd, recorded_at, metadata_json
			FROM usage_records WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	rec, err := scanUsageRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.UsageRecord{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("usage record %q not found", id))
	}
	return rec, err
}

// ListUsage returns tenant-scoped UsageRecords ordered by recorded_at DESC, id ASC.
func (r *MeteringRepo) ListUsage(ctx context.Context, filter UsageFilter) ([]domain.UsageRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses, args := buildUsageWhereClauses(tid, filter)
	limit := normalizeCatalogLimit(filter.Limit)
	query := `
		SELECT id, workstream_id, session_id, provider, model, billing_mode,
			input_tokens, output_tokens, cached_tokens, cost_usd, recorded_at, metadata_json
		FROM usage_records
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY recorded_at DESC, id ASC LIMIT ?`
	args = append(args, limit)

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list usage_records: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]domain.UsageRecord, 0)
	for rows.Next() {
		rec, scanErr := scanUsageRecord(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan usage_record: %w", scanErr)
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// AggregateUsage computes cumulative token and USD totals over matching
// tenant-scoped UsageRecords.
func (r *MeteringRepo) AggregateUsage(ctx context.Context, filter UsageFilter) (UsageAggregate, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return UsageAggregate{}, err
	}
	clauses, args := buildUsageWhereClauses(tid, filter)
	query := `
		SELECT COUNT(*),
			COALESCE(SUM(input_tokens), 0),
			COALESCE(SUM(output_tokens), 0),
			COALESCE(SUM(cached_tokens), 0),
			COALESCE(SUM(cost_usd), 0)
		FROM usage_records
		WHERE ` + strings.Join(clauses, " AND ")
	var agg UsageAggregate
	if err := r.dbtx.QueryRowContext(ctx, r.rebind(query), args...).Scan(
		&agg.RecordCount,
		&agg.InputTokens,
		&agg.OutputTokens,
		&agg.CachedTokens,
		&agg.TotalCostUSD,
	); err != nil {
		return UsageAggregate{}, fmt.Errorf("aggregate usage_records: %w", err)
	}
	agg.TotalTokens = agg.InputTokens + agg.OutputTokens + agg.CachedTokens
	return agg, nil
}

// AggregateUsageBySessions computes cumulative token and USD totals grouped by
// session_id for the requested tenant-scoped sessionIDs in a single batched
// query (avoiding N+1 lookups on session/list).
func (r *MeteringRepo) AggregateUsageBySessions(ctx context.Context, sessionIDs []string) (map[string]UsageAggregate, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	out := make(map[string]UsageAggregate, len(sessionIDs))
	if len(sessionIDs) == 0 {
		return out, nil
	}
	unique := make([]string, 0, len(sessionIDs))
	seen := make(map[string]struct{}, len(sessionIDs))
	for _, raw := range sessionIDs {
		sid := strings.TrimSpace(raw)
		if sid == "" {
			continue
		}
		if _, dup := seen[sid]; dup {
			continue
		}
		seen[sid] = struct{}{}
		unique = append(unique, sid)
	}
	if len(unique) == 0 {
		return out, nil
	}

	const chunkSize = 200
	for start := 0; start < len(unique); start += chunkSize {
		end := min(start+chunkSize, len(unique))
		if err := r.aggregateUsageChunk(ctx, tid, unique[start:end], out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (r *MeteringRepo) aggregateUsageChunk(ctx context.Context, tid string, chunk []string, out map[string]UsageAggregate) error {
	placeholders := make([]string, len(chunk))
	args := make([]any, 0, 1+len(chunk))
	args = append(args, tid)
	for i, sid := range chunk {
		placeholders[i] = "?"
		args = append(args, sid)
	}
	query := `
		SELECT session_id, COUNT(*),
			COALESCE(SUM(input_tokens), 0),
			COALESCE(SUM(output_tokens), 0),
			COALESCE(SUM(cached_tokens), 0),
			COALESCE(SUM(cost_usd), 0)
		FROM usage_records
		WHERE tenant_id = ? AND session_id IN (` + strings.Join(placeholders, ", ") + `)
		GROUP BY session_id`
	rows, qerr := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
	if qerr != nil {
		return fmt.Errorf("aggregate usage_records by sessions: %w", qerr)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var sid string
		var agg UsageAggregate
		if scanErr := rows.Scan(
			&sid,
			&agg.RecordCount,
			&agg.InputTokens,
			&agg.OutputTokens,
			&agg.CachedTokens,
			&agg.TotalCostUSD,
		); scanErr != nil {
			return fmt.Errorf("scan usage_records by session: %w", scanErr)
		}
		agg.TotalTokens = agg.InputTokens + agg.OutputTokens + agg.CachedTokens
		if agg.RecordCount > 0 {
			out[sid] = agg
		}
	}
	if rerr := rows.Err(); rerr != nil {
		return fmt.Errorf("iterate usage_records by sessions: %w", rerr)
	}
	return nil
}

// UpsertQuotaWindow inserts or updates a tenant-scoped QuotaWindow keyed by
// (tenant_id, scope, scope_id, period).
func (r *MeteringRepo) UpsertQuotaWindow(ctx context.Context, q domain.QuotaWindow) (domain.QuotaWindow, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.QuotaWindow{}, err
	}
	if err := q.Validate(); err != nil {
		return domain.QuotaWindow{}, err
	}
	scope := strings.ToLower(strings.TrimSpace(q.Scope))
	scopeID := strings.TrimSpace(q.ScopeID)
	period := strings.ToLower(strings.TrimSpace(q.Period))
	nowEpoch := timeToEpoch(r.now())

	var existingID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM quota_windows WHERE tenant_id = ? AND scope = ? AND scope_id = ? AND period = ?"),
		tid, scope, scopeID, period,
	).Scan(&existingID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return domain.QuotaWindow{}, fmt.Errorf("lookup quota_window: %w", err)
	}

	if existingID != "" {
		if _, err := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				UPDATE quota_windows
				SET limit_usd = ?, spent_usd = ?, limit_tokens = ?, spent_tokens = ?,
					window_start = ?, window_end = ?, updated_at = ?
				WHERE tenant_id = ? AND id = ?
			`),
			q.LimitUSD,
			q.SpentUSD,
			q.LimitTokens,
			q.SpentTokens,
			timeToEpoch(q.WindowStart),
			timeToEpoch(q.WindowEnd),
			nowEpoch,
			tid,
			existingID,
		); err != nil {
			return domain.QuotaWindow{}, fmt.Errorf("update quota_window %q: %w", existingID, err)
		}
		return r.GetQuotaWindow(ctx, existingID)
	}

	id := strings.TrimSpace(q.ID)
	if id == "" {
		id = "qw-" + randomHex(6)
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO quota_windows (
				tenant_id, id, scope, scope_id, period,
				limit_usd, spent_usd, limit_tokens, spent_tokens,
				window_start, window_end, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		tid,
		id,
		scope,
		scopeID,
		period,
		q.LimitUSD,
		q.SpentUSD,
		q.LimitTokens,
		q.SpentTokens,
		timeToEpoch(q.WindowStart),
		timeToEpoch(q.WindowEnd),
		nowEpoch,
	); err != nil {
		return domain.QuotaWindow{}, fmt.Errorf("insert quota_window %q: %w", id, err)
	}
	return r.GetQuotaWindow(ctx, id)
}

// GetQuotaWindow fetches a tenant-scoped QuotaWindow by ID.
func (r *MeteringRepo) GetQuotaWindow(ctx context.Context, id string) (domain.QuotaWindow, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.QuotaWindow{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, scope, scope_id, period, limit_usd, spent_usd,
				limit_tokens, spent_tokens, window_start, window_end, updated_at
			FROM quota_windows WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	q, err := scanQuotaWindow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.QuotaWindow{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("quota window %q not found", id))
	}
	return q, err
}

// GetQuotaWindowByKey fetches a tenant-scoped QuotaWindow by (scope, scopeID, period).
func (r *MeteringRepo) GetQuotaWindowByKey(ctx context.Context, scope, scopeID, period string) (domain.QuotaWindow, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.QuotaWindow{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, scope, scope_id, period, limit_usd, spent_usd,
				limit_tokens, spent_tokens, window_start, window_end, updated_at
			FROM quota_windows WHERE tenant_id = ? AND scope = ? AND scope_id = ? AND period = ?
		`),
		tid,
		strings.ToLower(strings.TrimSpace(scope)),
		strings.TrimSpace(scopeID),
		strings.ToLower(strings.TrimSpace(period)),
	)
	q, err := scanQuotaWindow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.QuotaWindow{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("quota window %s/%s/%s not found", scope, scopeID, period))
	}
	return q, err
}

// ListQuotaWindows lists tenant-scoped QuotaWindows ordered by scope, scope_id, period.
func (r *MeteringRepo) ListQuotaWindows(ctx context.Context, filter QuotaWindowFilter) ([]domain.QuotaWindow, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if sc := strings.ToLower(strings.TrimSpace(filter.Scope)); sc != "" {
		clauses = append(clauses, "scope = ?")
		args = append(args, sc)
	}
	if sid := strings.TrimSpace(filter.ScopeID); sid != "" {
		clauses = append(clauses, "scope_id = ?")
		args = append(args, sid)
	}
	if per := strings.ToLower(strings.TrimSpace(filter.Period)); per != "" {
		clauses = append(clauses, "period = ?")
		args = append(args, per)
	}
	limit := normalizeCatalogLimit(filter.Limit)
	query := `
		SELECT id, scope, scope_id, period, limit_usd, spent_usd,
			limit_tokens, spent_tokens, window_start, window_end, updated_at
		FROM quota_windows
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY scope ASC, scope_id ASC, period ASC, id ASC LIMIT ?`
	args = append(args, limit)

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list quota_windows: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]domain.QuotaWindow, 0)
	for rows.Next() {
		q, scanErr := scanQuotaWindow(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan quota_window: %w", scanErr)
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

func buildUsageWhereClauses(tid string, filter UsageFilter) ([]string, []any) {
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if ws := strings.TrimSpace(filter.WorkstreamID); ws != "" {
		clauses = append(clauses, "workstream_id = ?")
		args = append(args, ws)
	}
	if sid := strings.TrimSpace(filter.SessionID); sid != "" {
		clauses = append(clauses, "session_id = ?")
		args = append(args, sid)
	}
	if prov := strings.TrimSpace(filter.Provider); prov != "" {
		clauses = append(clauses, "provider = ?")
		args = append(args, prov)
	}
	if model := strings.TrimSpace(filter.Model); model != "" {
		clauses = append(clauses, "model = ?")
		args = append(args, model)
	}
	if bm := strings.ToLower(strings.TrimSpace(filter.BillingMode)); bm != "" {
		clauses = append(clauses, "billing_mode = ?")
		args = append(args, bm)
	}
	if filter.Since != nil && !filter.Since.IsZero() {
		clauses = append(clauses, "recorded_at >= ?")
		args = append(args, timeToEpoch(*filter.Since))
	}
	if filter.Until != nil && !filter.Until.IsZero() {
		clauses = append(clauses, "recorded_at <= ?")
		args = append(args, timeToEpoch(*filter.Until))
	}
	return clauses, args
}

func scanUsageRecord(sc scanner) (domain.UsageRecord, error) {
	var rec domain.UsageRecord
	var recordedEpoch float64
	var metaRaw string
	if err := sc.Scan(
		&rec.ID, &rec.WorkstreamID, &rec.SessionID, &rec.Provider, &rec.Model,
		&rec.BillingMode, &rec.InputTokens, &rec.OutputTokens, &rec.CachedTokens,
		&rec.CostUSD, &recordedEpoch, &metaRaw,
	); err != nil {
		return domain.UsageRecord{}, err
	}
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.UsageRecord{}, fmt.Errorf("decode usage_record metadata: %w", err)
	}
	rec.RecordedAt = epochToTime(recordedEpoch)
	rec.Metadata = meta
	return rec, nil
}

func scanQuotaWindow(sc scanner) (domain.QuotaWindow, error) {
	var q domain.QuotaWindow
	var startEpoch, endEpoch, updatedEpoch float64
	if err := sc.Scan(
		&q.ID, &q.Scope, &q.ScopeID, &q.Period, &q.LimitUSD, &q.SpentUSD,
		&q.LimitTokens, &q.SpentTokens, &startEpoch, &endEpoch, &updatedEpoch,
	); err != nil {
		return domain.QuotaWindow{}, err
	}
	q.WindowStart = epochToTime(startEpoch)
	q.WindowEnd = epochToTime(endEpoch)
	q.UpdatedAt = epochToTime(updatedEpoch)
	return q, nil
}
