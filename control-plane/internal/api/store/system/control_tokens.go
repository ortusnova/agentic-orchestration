package system

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// ControlTokenRecord is the persisted row in the global control_tokens table.
// Lookups resolve globally by TokenHash, while lifecycle writes and job/session
// revocations are strictly scoped by TenantID.
type ControlTokenRecord struct {
	TokenHash   string
	TenantID    domain.TenantID
	Job         string
	Attempt     int64
	SessionID   string
	GrantJSON   string
	CreatedAtNS int64
	ExpiresAtNS int64
}

// ControlTokenRepo manages tenant-bound control_tokens inside a Store.System
// unit of work.
type ControlTokenRepo struct {
	db      DBTX
	dialect Dialect
}

func (r *ControlTokenRepo) checkDB() error {
	if r == nil || r.db == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "system control token repository database handle is nil")
	}
	return nil
}

// Put persists or updates a control token keyed by TokenHash. Requires a valid
// non-empty TenantID and non-empty TokenHash fail-closed.
func (r *ControlTokenRepo) Put(ctx context.Context, rec ControlTokenRecord) error {
	if err := r.checkDB(); err != nil {
		return err
	}
	tenantID := rec.TenantID.Normalized()
	if err := tenantID.Validate(); err != nil {
		return err
	}
	hash := strings.TrimSpace(rec.TokenHash)
	if hash == "" {
		return domain.NewError(domain.ErrCodeValidation, "token_hash is required")
	}
	grantJSON := rec.GrantJSON
	if strings.TrimSpace(grantJSON) == "" {
		grantJSON = "{}"
	}

	query := rebind(r.dialect, `
		INSERT INTO control_tokens (token_hash, tenant_id, job, attempt, session_id, grant_json, created_at_ns, expires_at_ns)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (token_hash) DO UPDATE SET
			tenant_id = EXCLUDED.tenant_id,
			job = EXCLUDED.job,
			attempt = EXCLUDED.attempt,
			session_id = EXCLUDED.session_id,
			grant_json = EXCLUDED.grant_json,
			created_at_ns = EXCLUDED.created_at_ns,
			expires_at_ns = EXCLUDED.expires_at_ns
	`)
	if _, err := r.db.ExecContext(
		ctx,
		query,
		hash,
		string(tenantID),
		strings.TrimSpace(rec.Job),
		rec.Attempt,
		strings.TrimSpace(rec.SessionID),
		grantJSON,
		rec.CreatedAtNS,
		rec.ExpiresAtNS,
	); err != nil {
		return fmt.Errorf("put control token: %w", err)
	}
	return nil
}

// Lookup looks up a control token globally by tokenHash. Returns (nil, nil) if
// missing. If ExpiresAtNS > 0 and nowNS >= ExpiresAtNS, deletes the expired row
// and returns (nil, nil).
func (r *ControlTokenRepo) Lookup(ctx context.Context, tokenHash string, nowNS int64) (*ControlTokenRecord, error) {
	if err := r.checkDB(); err != nil {
		return nil, err
	}
	hash := strings.TrimSpace(tokenHash)
	if hash == "" {
		return nil, nil
	}

	var (
		rec         ControlTokenRecord
		tenantIDStr string
	)
	err := r.db.QueryRowContext(
		ctx,
		rebind(r.dialect, `
			SELECT token_hash, tenant_id, job, attempt, session_id, grant_json, created_at_ns, expires_at_ns
			FROM control_tokens
			WHERE token_hash = ?
		`),
		hash,
	).Scan(
		&rec.TokenHash,
		&tenantIDStr,
		&rec.Job,
		&rec.Attempt,
		&rec.SessionID,
		&rec.GrantJSON,
		&rec.CreatedAtNS,
		&rec.ExpiresAtNS,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lookup control token: %w", err)
	}
	rec.TenantID = domain.TenantID(tenantIDStr)

	if rec.ExpiresAtNS > 0 && nowNS >= rec.ExpiresAtNS {
		if _, delErr := r.db.ExecContext(
			ctx,
			rebind(r.dialect, `DELETE FROM control_tokens WHERE token_hash = ? AND expires_at_ns > 0 AND expires_at_ns <= ?`),
			rec.TokenHash,
			nowNS,
		); delErr != nil {
			return nil, fmt.Errorf("delete expired control token: %w", delErr)
		}
		return nil, nil
	}
	return &rec, nil
}

// RevokeByHash deletes the control token matching tokenHash and returns the
// number of rows affected.
func (r *ControlTokenRepo) RevokeByHash(ctx context.Context, tokenHash string) (int, error) {
	if err := r.checkDB(); err != nil {
		return 0, err
	}
	hash := strings.TrimSpace(tokenHash)
	if hash == "" {
		return 0, nil
	}

	res, err := r.db.ExecContext(
		ctx,
		rebind(r.dialect, `DELETE FROM control_tokens WHERE token_hash = ?`),
		hash,
	)
	if err != nil {
		return 0, fmt.Errorf("revoke control token by hash: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("rows affected revoking control token by hash: %w", err)
	}
	return int(n), nil
}

// RevokeByJob deletes control tokens scoped to tenantID and job (and attempt
// when attempt > 0). Fails closed on empty/invalid tenantID or empty job.
func (r *ControlTokenRepo) RevokeByJob(ctx context.Context, tenantID domain.TenantID, job string, attempt int64) (int, error) {
	if err := r.checkDB(); err != nil {
		return 0, err
	}
	cleanTenantID := tenantID.Normalized()
	if err := cleanTenantID.Validate(); err != nil {
		return 0, err
	}
	cleanJob := strings.TrimSpace(job)
	if cleanJob == "" {
		return 0, domain.NewError(domain.ErrCodeValidation, "job is required")
	}

	var (
		res sql.Result
		err error
	)
	if attempt > 0 {
		res, err = r.db.ExecContext(
			ctx,
			rebind(r.dialect, `DELETE FROM control_tokens WHERE tenant_id = ? AND job = ? AND attempt = ?`),
			string(cleanTenantID), cleanJob, attempt,
		)
	} else {
		res, err = r.db.ExecContext(
			ctx,
			rebind(r.dialect, `DELETE FROM control_tokens WHERE tenant_id = ? AND job = ?`),
			string(cleanTenantID), cleanJob,
		)
	}
	if err != nil {
		return 0, fmt.Errorf("revoke control tokens by job: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("rows affected revoking control tokens by job: %w", err)
	}
	return int(n), nil
}

// RevokeBySession deletes control tokens scoped to tenantID and sessionID.
// Fails closed on empty/invalid tenantID or empty sessionID.
func (r *ControlTokenRepo) RevokeBySession(ctx context.Context, tenantID domain.TenantID, sessionID string) (int, error) {
	if err := r.checkDB(); err != nil {
		return 0, err
	}
	cleanTenantID := tenantID.Normalized()
	if err := cleanTenantID.Validate(); err != nil {
		return 0, err
	}
	cleanSessionID := strings.TrimSpace(sessionID)
	if cleanSessionID == "" {
		return 0, domain.NewError(domain.ErrCodeValidation, "session_id is required")
	}

	res, err := r.db.ExecContext(
		ctx,
		rebind(r.dialect, `DELETE FROM control_tokens WHERE tenant_id = ? AND session_id = ?`),
		string(cleanTenantID), cleanSessionID,
	)
	if err != nil {
		return 0, fmt.Errorf("revoke control tokens by session: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("rows affected revoking control tokens by session: %w", err)
	}
	return int(n), nil
}

// SweepExpired deletes all control tokens whose expires_at_ns is positive and
// at or before nowNS, returning the number of rows deleted.
func (r *ControlTokenRepo) SweepExpired(ctx context.Context, nowNS int64) (int, error) {
	if err := r.checkDB(); err != nil {
		return 0, err
	}
	res, err := r.db.ExecContext(
		ctx,
		rebind(r.dialect, `DELETE FROM control_tokens WHERE expires_at_ns > 0 AND expires_at_ns <= ?`),
		nowNS,
	)
	if err != nil {
		return 0, fmt.Errorf("sweep expired control tokens: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("rows affected sweeping expired control tokens: %w", err)
	}
	return int(n), nil
}
