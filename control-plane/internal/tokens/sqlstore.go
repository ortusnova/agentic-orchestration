package tokens

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Compile-time check that *SQLStore satisfies TokenStore.
var _ TokenStore = (*SQLStore)(nil)

// SQLStore persists active attempt and interactive session tokens in the
// `control_tokens` table (migration 004) so multi-replica `ao-control`
// deployments share mint/introspect/revoke state across replicas and restarts.
type SQLStore struct {
	db         *sql.DB
	isPostgres bool
}

// NewSQLStore constructs a SQL-backed TokenStore using an already-migrated
// PostgreSQL (`isPostgres=true`) or SQLite (`isPostgres=false`) `*sql.DB`.
func NewSQLStore(db *sql.DB, isPostgres bool) *SQLStore {
	return &SQLStore{db: db, isPostgres: isPostgres}
}

func timeToUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}

func unixNanoToTime(ns int64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

const (
	queryPutPG = `
		INSERT INTO control_tokens (token_hash, job, attempt, session_id, grant_json, created_at_ns, expires_at_ns)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (token_hash) DO UPDATE SET
			job = EXCLUDED.job,
			attempt = EXCLUDED.attempt,
			session_id = EXCLUDED.session_id,
			grant_json = EXCLUDED.grant_json,
			created_at_ns = EXCLUDED.created_at_ns,
			expires_at_ns = EXCLUDED.expires_at_ns`
	queryPutSQLite = `
		INSERT INTO control_tokens (token_hash, job, attempt, session_id, grant_json, created_at_ns, expires_at_ns)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (token_hash) DO UPDATE SET
			job = EXCLUDED.job,
			attempt = EXCLUDED.attempt,
			session_id = EXCLUDED.session_id,
			grant_json = EXCLUDED.grant_json,
			created_at_ns = EXCLUDED.created_at_ns,
			expires_at_ns = EXCLUDED.expires_at_ns`

	queryLookupPG     = `SELECT grant_json, created_at_ns, expires_at_ns FROM control_tokens WHERE token_hash = $1`
	queryLookupSQLite = `SELECT grant_json, created_at_ns, expires_at_ns FROM control_tokens WHERE token_hash = ?`

	queryDeleteExpiredOnePG     = `DELETE FROM control_tokens WHERE token_hash = $1 AND expires_at_ns > 0 AND expires_at_ns <= $2`
	queryDeleteExpiredOneSQLite = `DELETE FROM control_tokens WHERE token_hash = ? AND expires_at_ns > 0 AND expires_at_ns <= ?`

	queryRevokeHashPG     = `DELETE FROM control_tokens WHERE token_hash = $1`
	queryRevokeHashSQLite = `DELETE FROM control_tokens WHERE token_hash = ?`

	queryRevokeJobAttemptPG     = `DELETE FROM control_tokens WHERE job = $1 AND attempt = $2`
	queryRevokeJobAttemptSQLite = `DELETE FROM control_tokens WHERE job = ? AND attempt = ?`

	queryRevokeJobPG     = `DELETE FROM control_tokens WHERE job = $1`
	queryRevokeJobSQLite = `DELETE FROM control_tokens WHERE job = ?`

	queryRevokeSessionPG     = `DELETE FROM control_tokens WHERE session_id = $1`
	queryRevokeSessionSQLite = `DELETE FROM control_tokens WHERE session_id = ?`

	querySweepExpiredPG     = `DELETE FROM control_tokens WHERE expires_at_ns > 0 AND expires_at_ns <= $1`
	querySweepExpiredSQLite = `DELETE FROM control_tokens WHERE expires_at_ns > 0 AND expires_at_ns <= ?`
)

// Put persists an active attempt or session token record keyed by its SHA-256 hash.
func (s *SQLStore) Put(ctx context.Context, rec TokenRecord) error {
	if s.db == nil {
		return errors.New("tokens sql store: database handle is nil")
	}
	grantRaw, err := json.Marshal(rec.Grant.Clone())
	if err != nil {
		return fmt.Errorf("marshal token grant: %w", err)
	}
	hashHex := hex.EncodeToString(rec.Hash[:])
	// #nosec G115 -- attempt counters are small sequential integers well within int64 range
	attempt := int64(rec.Grant.Attempt)
	createdNS := timeToUnixNano(rec.CreatedAt)
	expiresNS := timeToUnixNano(rec.ExpiresAt)
	if s.isPostgres {
		_, err = s.db.ExecContext(ctx, queryPutPG, hashHex, rec.Grant.Job, attempt, rec.Grant.SessionID, string(grantRaw), createdNS, expiresNS)
	} else {
		_, err = s.db.ExecContext(ctx, queryPutSQLite, hashHex, rec.Grant.Job, attempt, rec.Grant.SessionID, string(grantRaw), createdNS, expiresNS)
	}
	if err != nil {
		return fmt.Errorf("put control token: %w", err)
	}
	return nil
}

// Lookup returns the active, unexpired TokenRecord matching hash, or nil when
// missing or expired.
func (s *SQLStore) Lookup(ctx context.Context, hash [sha256.Size]byte, now time.Time) (*TokenRecord, error) {
	if s.db == nil {
		return nil, errors.New("tokens sql store: database handle is nil")
	}
	hashHex := hex.EncodeToString(hash[:])
	var (
		grantRaw    string
		createdAtNS int64
		expiresAtNS int64
		row         *sql.Row
	)
	if s.isPostgres {
		row = s.db.QueryRowContext(ctx, queryLookupPG, hashHex)
	} else {
		row = s.db.QueryRowContext(ctx, queryLookupSQLite, hashHex)
	}
	err := row.Scan(&grantRaw, &createdAtNS, &expiresAtNS)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lookup control token: %w", err)
	}
	expiresAt := unixNanoToTime(expiresAtNS)
	if !expiresAt.IsZero() && !now.Before(expiresAt) {
		nowNS := timeToUnixNano(now)
		if s.isPostgres {
			_, _ = s.db.ExecContext(ctx, queryDeleteExpiredOnePG, hashHex, nowNS)
		} else {
			_, _ = s.db.ExecContext(ctx, queryDeleteExpiredOneSQLite, hashHex, nowNS)
		}
		return nil, nil
	}
	var grant Grant
	if err := json.Unmarshal([]byte(grantRaw), &grant); err != nil {
		return nil, fmt.Errorf("unmarshal token grant: %w", err)
	}
	return &TokenRecord{
		Hash:      hash,
		Grant:     grant.Clone(),
		CreatedAt: unixNanoToTime(createdAtNS),
		ExpiresAt: expiresAt,
	}, nil
}

// RevokeByHash removes the token matching hash, returning 1 if removed or 0.
func (s *SQLStore) RevokeByHash(ctx context.Context, hash [sha256.Size]byte) (int, error) {
	if s.db == nil {
		return 0, errors.New("tokens sql store: database handle is nil")
	}
	hashHex := hex.EncodeToString(hash[:])
	var (
		res sql.Result
		err error
	)
	if s.isPostgres {
		res, err = s.db.ExecContext(ctx, queryRevokeHashPG, hashHex)
	} else {
		res, err = s.db.ExecContext(ctx, queryRevokeHashSQLite, hashHex)
	}
	if err != nil {
		return 0, fmt.Errorf("revoke control token by hash: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("rows affected revoking control token by hash: %w", err)
	}
	return int(n), nil
}

// RevokeByJob removes all tokens matching job (and attempt when attempt > 0).
func (s *SQLStore) RevokeByJob(ctx context.Context, job string, attempt uint64) (int, error) {
	if s.db == nil {
		return 0, errors.New("tokens sql store: database handle is nil")
	}
	var (
		res sql.Result
		err error
	)
	if attempt > 0 {
		// #nosec G115 -- attempt counters are small sequential integers well within int64 range
		att := int64(attempt)
		if s.isPostgres {
			res, err = s.db.ExecContext(ctx, queryRevokeJobAttemptPG, job, att)
		} else {
			res, err = s.db.ExecContext(ctx, queryRevokeJobAttemptSQLite, job, att)
		}
	} else {
		if s.isPostgres {
			res, err = s.db.ExecContext(ctx, queryRevokeJobPG, job)
		} else {
			res, err = s.db.ExecContext(ctx, queryRevokeJobSQLite, job)
		}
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

// RevokeBySession removes all tokens matching sessionID.
func (s *SQLStore) RevokeBySession(ctx context.Context, sessionID string) (int, error) {
	if s.db == nil {
		return 0, errors.New("tokens sql store: database handle is nil")
	}
	var (
		res sql.Result
		err error
	)
	if s.isPostgres {
		res, err = s.db.ExecContext(ctx, queryRevokeSessionPG, sessionID)
	} else {
		res, err = s.db.ExecContext(ctx, queryRevokeSessionSQLite, sessionID)
	}
	if err != nil {
		return 0, fmt.Errorf("revoke control tokens by session: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("rows affected revoking control tokens by session: %w", err)
	}
	return int(n), nil
}

// SweepExpired removes all tokens whose expiry is at or before now.
func (s *SQLStore) SweepExpired(ctx context.Context, now time.Time) (int, error) {
	if s.db == nil {
		return 0, errors.New("tokens sql store: database handle is nil")
	}
	nowNS := timeToUnixNano(now)
	var (
		res sql.Result
		err error
	)
	if s.isPostgres {
		res, err = s.db.ExecContext(ctx, querySweepExpiredPG, nowNS)
	} else {
		res, err = s.db.ExecContext(ctx, querySweepExpiredSQLite, nowNS)
	}
	if err != nil {
		return 0, fmt.Errorf("sweep expired control tokens: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("rows affected sweeping control tokens: %w", err)
	}
	return int(n), nil
}
