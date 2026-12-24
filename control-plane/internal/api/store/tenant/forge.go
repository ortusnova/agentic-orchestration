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

// ForgeRepo is the tenant-scoped repository for forge_sync_state and
// append-only forge_webhook_events.
type ForgeRepo struct {
	repoBase
}

// RecordWebhookEvent inserts a webhook delivery ID once per tenant for replay
// deduplication. Returns true if the event is new, false on replay.
// Strictly preserves the invariant that webhook ingestion NEVER advances
// forge_sync_state.cursor_updated_at or last_pr_number.
func (r *ForgeRepo) RecordWebhookEvent(ctx context.Context, evt domain.ForgeWebhookEvent) (bool, error) {
	tid, err := r.requireTenant()
	if err != nil {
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
	nowEpoch := timeToEpoch(r.now())
	res, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO forge_webhook_events
				(tenant_id, forge_kind, delivery_id, event_type, repository, payload_sha256, status, received_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (tenant_id, forge_kind, delivery_id) DO NOTHING
		`),
		tid, string(evt.ForgeKind), did, strings.TrimSpace(evt.EventType), strings.TrimSpace(evt.Repository),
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
func (r *ForgeRepo) RecordWebhookReceipt(ctx context.Context, forgeKind domain.ForgeKind, repo, deliveryID string) (domain.ForgeSyncState, error) {
	now := r.now()
	return r.UpdateForgeSyncState(ctx, ForgeSyncUpdate{
		ForgeKind:      forgeKind,
		Repository:     repo,
		LastDeliveryID: &deliveryID,
		LastWebhookAt:  &now,
	})
}

// GetForgeSyncState retrieves sync state for (tenant_id, forge_kind, repository).
func (r *ForgeRepo) GetForgeSyncState(ctx context.Context, forgeKind domain.ForgeKind, repo string) (domain.ForgeSyncState, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ForgeSyncState{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
				last_webhook_at, last_poll_at, last_error, synced_count, updated_at
			FROM forge_sync_state WHERE tenant_id = ? AND forge_kind = ? AND repository = ?
		`),
		tid, string(forgeKind), strings.TrimSpace(repo),
	)
	st, err := scanForgeSyncState(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ForgeSyncState{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("forge sync state for %s/%s not found", forgeKind, repo))
	}
	return st, err
}

// ListForgeSyncStates lists tenant-scoped forge_sync_state rows optionally
// filtered by forgeKind or repo.
func (r *ForgeRepo) ListForgeSyncStates(ctx context.Context, forgeKind domain.ForgeKind, repo string) ([]domain.ForgeSyncState, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if forgeKind != "" {
		clauses = append(clauses, "forge_kind = ?")
		args = append(args, string(forgeKind))
	}
	if repoTrimmed := strings.TrimSpace(repo); repoTrimmed != "" {
		clauses = append(clauses, "repository = ?")
		args = append(args, repoTrimmed)
	}
	query := `
		SELECT forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
			last_webhook_at, last_poll_at, last_error, synced_count, updated_at
		FROM forge_sync_state
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY forge_kind ASC, repository ASC`

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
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
// for (tenant_id, forge_kind, repository) on the caller's injected DBTX.
func (r *ForgeRepo) UpdateForgeSyncState(ctx context.Context, upd ForgeSyncUpdate) (domain.ForgeSyncState, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ForgeSyncState{}, err
	}
	if !domain.IsValidForgeKind(upd.ForgeKind) {
		return domain.ForgeSyncState{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid forge_kind %q", upd.ForgeKind))
	}
	repo := strings.TrimSpace(upd.Repository)
	if !strings.Contains(repo, "/") {
		return domain.ForgeSyncState{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid repository %q", upd.Repository))
	}

	nowEpoch := timeToEpoch(r.now())
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
				last_webhook_at, last_poll_at, last_error, synced_count, updated_at
			FROM forge_sync_state WHERE tenant_id = ? AND forge_kind = ? AND repository = ?
		`),
		tid, string(upd.ForgeKind), repo,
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
		if _, execErr := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				INSERT INTO forge_sync_state
					(tenant_id, forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
					 last_webhook_at, last_poll_at, last_error, synced_count, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`),
			tid, string(upd.ForgeKind), repo, newCursor, newPR, newDeliv,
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

		if _, execErr := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				UPDATE forge_sync_state
				SET cursor_updated_at = ?, last_pr_number = ?, last_delivery_id = ?,
					last_webhook_at = ?, last_poll_at = ?, last_error = ?,
					synced_count = ?, updated_at = ?
				WHERE tenant_id = ? AND forge_kind = ? AND repository = ?
			`),
			newCursor, newPR, newDeliv,
			nullableTimeToEpoch(newWh), nullableTimeToEpoch(newPoll),
			newErr, newCount, nowEpoch, tid, string(upd.ForgeKind), repo,
		); execErr != nil {
			return domain.ForgeSyncState{}, fmt.Errorf("update forge_sync_state: %w", execErr)
		}
	}

	return r.GetForgeSyncState(ctx, upd.ForgeKind, repo)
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
