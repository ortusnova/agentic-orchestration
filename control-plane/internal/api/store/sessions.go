package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// SessionFilter filters ListSessions results.
type SessionFilter struct {
	OwnerPrincipal string
	Status         domain.SessionStatus
	Profile        string
	Limit          int
}

// SessionPatch specifies partial updates to an interactive session.
type SessionPatch struct {
	Status             *domain.SessionStatus
	Model              *string
	Provider           *string
	Backend            *string
	WorkerID           *string
	HatchetRunID       *string
	SandboxID          *string
	BrokerURL          *string
	ACPSessionID       *string
	CheckpointRef      *string
	CapabilityGrant    map[string]any
	IdleTimeoutSeconds *int
	TouchActivity      bool
	Metadata           map[string]any
}

// CreateSession inserts a new interactive sandbox session.
func (s *Store) CreateSession(ctx context.Context, sess domain.Session) (domain.Session, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Session{}, err
	}
	status := sess.Status
	if status == "" {
		status = domain.SessionStatusCreating
	}
	if !domain.IsValidSessionStatus(status) {
		return domain.Session{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid session status %q", status))
	}
	idleTimeout := sess.IdleTimeoutSeconds
	if idleTimeout == 0 {
		idleTimeout = 900
	}
	if idleTimeout <= 0 {
		return domain.Session{}, domain.NewError(domain.ErrCodeValidation, "idle_timeout_seconds must be positive")
	}
	sid := strings.TrimSpace(sess.ID)
	if sid == "" {
		sid = "isess-" + randomHex(6)
	}
	var exists string
	err := s.db.QueryRowContext(ctx, s.rebind("SELECT id FROM interactive_sessions WHERE id = ?"), sid).Scan(&exists)
	if err == nil {
		return domain.Session{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("interactive session %q already exists", sid))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.Session{}, fmt.Errorf("check session %q: %w", sid, err)
	}

	backend := strings.TrimSpace(sess.Backend)
	if backend == "" {
		if sess.Nested {
			backend = "smolvm"
		} else {
			backend = "gvisor"
		}
	}
	acpSessionID := strings.TrimSpace(sess.ACPSessionID)
	if acpSessionID == "" {
		acpSessionID = sid
	}
	now := s.now()
	nowEpoch := timeToEpoch(now)
	var hibernatedAt, stoppedAt any
	if status == domain.SessionStatusHibernated {
		hibernatedAt = nowEpoch
	}
	if status == domain.SessionStatusStopped {
		stoppedAt = nowEpoch
	}

	if _, err := s.db.ExecContext(
		ctx,
		s.rebind(`
			INSERT INTO interactive_sessions (
				id, owner_principal, owner_key, owner_groups_json, profile, workclass,
				status, workspace_uri, workspace_bindings_json, model, provider,
				nested, backend, worker_id, hatchet_run_id, sandbox_id, broker_url,
				acp_session_id, checkpoint_ref, capability_grant_json, idle_timeout_seconds,
				last_activity_at, hibernated_at, created_at, updated_at, stopped_at, metadata_json
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		sid,
		strings.TrimSpace(sess.OwnerPrincipal),
		strings.TrimSpace(sess.OwnerKey),
		marshalJSONSlice(sess.OwnerGroups),
		strings.TrimSpace(sess.Profile),
		strings.TrimSpace(sess.WorkClass),
		string(status),
		strings.TrimSpace(sess.WorkspaceURI),
		marshalJSONSlice(sess.WorkspaceBindings),
		strings.TrimSpace(sess.Model),
		strings.TrimSpace(sess.Provider),
		boolToInt(sess.Nested),
		backend,
		strings.TrimSpace(sess.WorkerID),
		strings.TrimSpace(sess.HatchetRunID),
		strings.TrimSpace(sess.SandboxID),
		strings.TrimSpace(sess.BrokerURL),
		acpSessionID,
		strings.TrimSpace(sess.CheckpointRef),
		marshalJSONObj(sess.CapabilityGrant),
		idleTimeout,
		nowEpoch,
		hibernatedAt,
		nowEpoch,
		nowEpoch,
		stoppedAt,
		marshalJSONObj(sess.Metadata),
	); err != nil {
		return domain.Session{}, fmt.Errorf("insert interactive_session %q: %w", sid, err)
	}
	return s.GetSession(ctx, sid)
}

// GetSession retrieves an interactive session by ID.
func (s *Store) GetSession(ctx context.Context, sessionID string) (domain.Session, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Session{}, err
	}
	return s.getSessionTx(ctx, s.db, sessionID)
}

func (s *Store) getSessionTx(ctx context.Context, q queryable, sessionID string) (domain.Session, error) {
	row := q.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT id, owner_principal, owner_key, owner_groups_json, profile, workclass,
				status, workspace_uri, workspace_bindings_json, model, provider,
				nested, backend, worker_id, hatchet_run_id, sandbox_id, broker_url,
				acp_session_id, checkpoint_ref, capability_grant_json, idle_timeout_seconds,
				last_activity_at, hibernated_at, created_at, updated_at, stopped_at, metadata_json
			FROM interactive_sessions WHERE id = ?
		`),
		strings.TrimSpace(sessionID),
	)
	sess, err := scanSession(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Session{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("interactive session %q not found", sessionID))
	}
	return sess, err
}

// ListSessions lists interactive sessions ordered by updated_at DESC, id ASC.
func (s *Store) ListSessions(ctx context.Context, filter SessionFilter) ([]domain.Session, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
	if p := strings.TrimSpace(filter.OwnerPrincipal); p != "" {
		clauses = append(clauses, "owner_principal = ?")
		args = append(args, p)
	}
	if filter.Status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, string(filter.Status))
	}
	if prof := strings.TrimSpace(filter.Profile); prof != "" {
		clauses = append(clauses, "profile = ?")
		args = append(args, prof)
	}
	limit := filter.Limit
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	query := `
		SELECT id, owner_principal, owner_key, owner_groups_json, profile, workclass,
			status, workspace_uri, workspace_bindings_json, model, provider,
			nested, backend, worker_id, hatchet_run_id, sandbox_id, broker_url,
			acp_session_id, checkpoint_ref, capability_grant_json, idle_timeout_seconds,
			last_activity_at, hibernated_at, created_at, updated_at, stopped_at, metadata_json
		FROM interactive_sessions
	`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY updated_at DESC, id ASC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list interactive_sessions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.Session
	for rows.Next() {
		sess, scanErr := scanSession(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan interactive_session: %w", scanErr)
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

// UpdateSession applies partial updates to an interactive session.
func (s *Store) UpdateSession(ctx context.Context, sessionID string, patch SessionPatch) (domain.Session, error) {
	if err := s.checkOpen(); err != nil {
		return domain.Session{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Session{}, fmt.Errorf("begin update interactive_session: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	existing, err := s.getSessionTx(ctx, tx, sessionID)
	if err != nil {
		return domain.Session{}, err
	}

	nextStatus := existing.Status
	if patch.Status != nil {
		if err := domain.ValidateSessionTransition(existing.Status, *patch.Status); err != nil {
			return domain.Session{}, err
		}
		nextStatus = *patch.Status
	}

	now := s.now()
	hibernatedAt := existing.HibernatedAt
	stoppedAt := existing.StoppedAt
	switch nextStatus {
	case domain.SessionStatusHibernated:
		t := now
		hibernatedAt = &t
	case domain.SessionStatusRunning:
		hibernatedAt = nil
		stoppedAt = nil
	case domain.SessionStatusStopped:
		t := now
		stoppedAt = &t
	}

	nextIdle := existing.IdleTimeoutSeconds
	if patch.IdleTimeoutSeconds != nil {
		if *patch.IdleTimeoutSeconds <= 0 {
			return domain.Session{}, domain.NewError(domain.ErrCodeValidation, "idle_timeout_seconds must be positive")
		}
		nextIdle = *patch.IdleTimeoutSeconds
	}

	mergedMeta := maps.Clone(existing.Metadata)
	if mergedMeta == nil {
		mergedMeta = map[string]any{}
	}
	maps.Copy(mergedMeta, patch.Metadata)

	grant := existing.CapabilityGrant
	if patch.CapabilityGrant != nil {
		grant = patch.CapabilityGrant
	}
	lastActivity := existing.LastActivityAt
	if patch.TouchActivity {
		lastActivity = now
	}

	applyStr := func(cur string, p *string) string {
		if p == nil {
			return cur
		}
		return strings.TrimSpace(*p)
	}

	if _, err := tx.ExecContext(
		ctx,
		s.rebind(`
			UPDATE interactive_sessions
			SET status = ?, model = ?, provider = ?, backend = ?, worker_id = ?,
				hatchet_run_id = ?, sandbox_id = ?, broker_url = ?, acp_session_id = ?,
				checkpoint_ref = ?, capability_grant_json = ?, idle_timeout_seconds = ?,
				last_activity_at = ?, hibernated_at = ?, updated_at = ?, stopped_at = ?,
				metadata_json = ?
			WHERE id = ?
		`),
		string(nextStatus),
		applyStr(existing.Model, patch.Model),
		applyStr(existing.Provider, patch.Provider),
		applyStr(existing.Backend, patch.Backend),
		applyStr(existing.WorkerID, patch.WorkerID),
		applyStr(existing.HatchetRunID, patch.HatchetRunID),
		applyStr(existing.SandboxID, patch.SandboxID),
		applyStr(existing.BrokerURL, patch.BrokerURL),
		applyStr(existing.ACPSessionID, patch.ACPSessionID),
		applyStr(existing.CheckpointRef, patch.CheckpointRef),
		marshalJSONObj(grant),
		nextIdle,
		timeToEpoch(lastActivity),
		nullableTimeToEpoch(hibernatedAt),
		timeToEpoch(now),
		nullableTimeToEpoch(stoppedAt),
		marshalJSONObj(mergedMeta),
		existing.ID,
	); err != nil {
		return domain.Session{}, fmt.Errorf("update interactive_session %q: %w", existing.ID, err)
	}

	updated, err := s.getSessionTx(ctx, tx, existing.ID)
	if err != nil {
		return domain.Session{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.Session{}, fmt.Errorf("commit update interactive_session: %w", err)
	}
	return updated, nil
}

// DeleteSession deletes an interactive session and its child grants/events.
func (s *Store) DeleteSession(ctx context.Context, sessionID string) (bool, error) {
	if err := s.checkOpen(); err != nil {
		return false, err
	}
	sid := strings.TrimSpace(sessionID)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin delete session: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, s.rebind("DELETE FROM interactive_session_grants WHERE session_id = ?"), sid); err != nil {
		return false, fmt.Errorf("delete session grants: %w", err)
	}
	if _, err := tx.ExecContext(ctx, s.rebind("DELETE FROM interactive_session_events WHERE session_id = ?"), sid); err != nil {
		return false, fmt.Errorf("delete session events: %w", err)
	}
	res, err := tx.ExecContext(ctx, s.rebind("DELETE FROM interactive_sessions WHERE id = ?"), sid)
	if err != nil {
		return false, fmt.Errorf("delete session: %w", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit delete session: %w", err)
	}
	return n > 0, nil
}

// ListIdleSessions returns running sessions whose idle timeout has elapsed at `now`.
func (s *Store) ListIdleSessions(ctx context.Context, now time.Time) ([]domain.Session, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = s.now()
	}
	rows, err := s.db.QueryContext(
		ctx,
		s.rebind(`
			SELECT id, owner_principal, owner_key, owner_groups_json, profile, workclass,
				status, workspace_uri, workspace_bindings_json, model, provider,
				nested, backend, worker_id, hatchet_run_id, sandbox_id, broker_url,
				acp_session_id, checkpoint_ref, capability_grant_json, idle_timeout_seconds,
				last_activity_at, hibernated_at, created_at, updated_at, stopped_at, metadata_json
			FROM interactive_sessions
			WHERE status = 'running' AND (? - last_activity_at) >= idle_timeout_seconds
			ORDER BY last_activity_at ASC, id ASC
		`),
		timeToEpoch(now),
	)
	if err != nil {
		return nil, fmt.Errorf("list idle sessions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.Session
	for rows.Next() {
		sess, scanErr := scanSession(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan idle session: %w", scanErr)
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

// RecordSessionGrant persists a time-bounded capability or path grant on a session.
func (s *Store) RecordSessionGrant(ctx context.Context, grant domain.SessionGrant) (domain.SessionGrant, error) {
	if err := s.checkOpen(); err != nil {
		return domain.SessionGrant{}, err
	}
	if !domain.IsValidSessionGrantKind(grant.GrantKind) {
		return domain.SessionGrant{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid grant_kind %q", grant.GrantKind))
	}
	target := strings.TrimSpace(grant.Target)
	if target == "" {
		return domain.SessionGrant{}, domain.NewError(domain.ErrCodeValidation, "grant target is required")
	}
	sid := strings.TrimSpace(grant.SessionID)
	if _, err := s.GetSession(ctx, sid); err != nil {
		return domain.SessionGrant{}, err
	}
	gid := strings.TrimSpace(grant.ID)
	if gid == "" {
		gid = "grant-" + randomHex(6)
	}
	now := s.now()
	expiresAt := grant.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = now.Add(15 * time.Minute)
	}
	if !expiresAt.After(now) {
		return domain.SessionGrant{}, domain.NewError(domain.ErrCodeValidation, "grant expires_at must be in the future")
	}

	if _, err := s.db.ExecContext(
		ctx,
		s.rebind(`
			INSERT INTO interactive_session_grants
				(id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL)
		`),
		gid, sid, string(grant.GrantKind), target, strings.TrimSpace(grant.GrantedBy),
		strings.TrimSpace(grant.Reason), timeToEpoch(expiresAt), timeToEpoch(now),
	); err != nil {
		return domain.SessionGrant{}, fmt.Errorf("insert session grant %q: %w", gid, err)
	}

	row := s.db.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at
			FROM interactive_session_grants WHERE id = ?
		`),
		gid,
	)
	return scanSessionGrant(row)
}

// ListSessionGrants lists grants attached to sessionID.
func (s *Store) ListSessionGrants(ctx context.Context, sessionID string, activeOnly bool, now time.Time) ([]domain.SessionGrant, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = s.now()
	}
	var rows *sql.Rows
	var err error
	if activeOnly {
		rows, err = s.db.QueryContext(
			ctx,
			s.rebind(`
				SELECT id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at
				FROM interactive_session_grants
				WHERE session_id = ? AND revoked_at IS NULL AND expires_at > ?
				ORDER BY created_at ASC, id ASC
			`),
			strings.TrimSpace(sessionID), timeToEpoch(now),
		)
	} else {
		rows, err = s.db.QueryContext(
			ctx,
			s.rebind(`
				SELECT id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at
				FROM interactive_session_grants
				WHERE session_id = ?
				ORDER BY created_at ASC, id ASC
			`),
			strings.TrimSpace(sessionID),
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list session grants: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.SessionGrant
	for rows.Next() {
		g, scanErr := scanSessionGrant(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan session grant: %w", scanErr)
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// AppendSessionEvent appends an ordered lifecycle event for sessionID.
func (s *Store) AppendSessionEvent(ctx context.Context, sessionID, eventType string, payload map[string]any) (domain.SessionEvent, error) {
	if err := s.checkOpen(); err != nil {
		return domain.SessionEvent{}, err
	}
	sid := strings.TrimSpace(sessionID)
	et := strings.TrimSpace(eventType)
	if sid == "" || et == "" {
		return domain.SessionEvent{}, domain.NewError(domain.ErrCodeValidation, "session_id and event_type are required")
	}
	now := s.now()
	var seq int64
	if err := s.db.QueryRowContext(
		ctx,
		s.rebind(`
			INSERT INTO interactive_session_events (session_id, event_type, payload_json, created_at)
			VALUES (?, ?, ?, ?)
			RETURNING seq
		`),
		sid, et, marshalJSONObj(payload), timeToEpoch(now),
	).Scan(&seq); err != nil {
		return domain.SessionEvent{}, fmt.Errorf("append session event: %w", err)
	}
	return domain.SessionEvent{
		Seq:       seq,
		SessionID: sid,
		EventType: et,
		Payload:   unmarshalJSONObj(marshalJSONObj(payload)),
		CreatedAt: now,
	}, nil
}

// ListSessionEvents lists session events with seq > afterSeq ordered by seq ASC.
func (s *Store) ListSessionEvents(ctx context.Context, sessionID string, afterSeq int64, limit int) ([]domain.SessionEvent, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 2000 {
		limit = 500
	}
	rows, err := s.db.QueryContext(
		ctx,
		s.rebind(`
			SELECT seq, session_id, event_type, payload_json, created_at
			FROM interactive_session_events
			WHERE session_id = ? AND seq > ?
			ORDER BY seq ASC
			LIMIT ?
		`),
		strings.TrimSpace(sessionID), afterSeq, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list session events: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.SessionEvent
	for rows.Next() {
		var ev domain.SessionEvent
		var payloadRaw string
		var createdEpoch float64
		if scanErr := rows.Scan(&ev.Seq, &ev.SessionID, &ev.EventType, &payloadRaw, &createdEpoch); scanErr != nil {
			return nil, fmt.Errorf("scan session event: %w", scanErr)
		}
		ev.Payload = unmarshalJSONObj(payloadRaw)
		ev.CreatedAt = epochToTime(createdEpoch)
		out = append(out, ev)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------------------
// Per-user provider credential connections
// ---------------------------------------------------------------------------

// UpsertProviderConnection records or reconnects a user's external provider connection.
func (s *Store) UpsertProviderConnection(ctx context.Context, conn domain.UserProviderConnection) (domain.UserProviderConnection, error) {
	if err := s.checkOpen(); err != nil {
		return domain.UserProviderConnection{}, err
	}
	p := strings.TrimSpace(conn.Principal)
	prov := strings.ToLower(strings.TrimSpace(conn.Provider))
	if p == "" || prov == "" {
		return domain.UserProviderConnection{}, domain.NewError(domain.ErrCodeValidation, "principal and provider are required")
	}

	var cleanScopes []string
	for _, sc := range conn.Scopes {
		if trimmed := strings.TrimSpace(sc); trimmed != "" {
			cleanScopes = append(cleanScopes, trimmed)
		}
	}
	nowEpoch := timeToEpoch(s.now())

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.UserProviderConnection{}, fmt.Errorf("begin upsert provider connection: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	row := tx.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT principal, provider, account, status, opt_in_autonomous, scopes_json,
				connected_at, revoked_at, updated_at, metadata_json
			FROM user_provider_connections WHERE principal = ? AND provider = ?
		`),
		p, prov,
	)
	existing, err := scanProviderConnection(row)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if _, execErr := tx.ExecContext(
			ctx,
			s.rebind(`
				INSERT INTO user_provider_connections
					(principal, provider, account, status, opt_in_autonomous, scopes_json, connected_at, revoked_at, updated_at, metadata_json)
				VALUES (?, ?, ?, 'connected', ?, ?, ?, NULL, ?, ?)
			`),
			p, prov, strings.TrimSpace(conn.Account), boolToInt(conn.OptInAutonomous),
			marshalJSONSlice(cleanScopes), nowEpoch, nowEpoch, marshalJSONObj(conn.Metadata),
		); execErr != nil {
			return domain.UserProviderConnection{}, fmt.Errorf("insert provider connection: %w", execErr)
		}
	case err != nil:
		return domain.UserProviderConnection{}, fmt.Errorf("lookup provider connection: %w", err)
	default:
		merged := maps.Clone(existing.Metadata)
		if merged == nil {
			merged = map[string]any{}
		}
		maps.Copy(merged, conn.Metadata)
		acct := firstNonEmptyStr(strings.TrimSpace(conn.Account), existing.Account)
		if _, execErr := tx.ExecContext(
			ctx,
			s.rebind(`
				UPDATE user_provider_connections
				SET account = ?, status = 'connected', opt_in_autonomous = ?, scopes_json = ?,
					connected_at = ?, revoked_at = NULL, updated_at = ?, metadata_json = ?
				WHERE principal = ? AND provider = ?
			`),
			acct, boolToInt(conn.OptInAutonomous), marshalJSONSlice(cleanScopes),
			nowEpoch, nowEpoch, marshalJSONObj(merged), p, prov,
		); execErr != nil {
			return domain.UserProviderConnection{}, fmt.Errorf("update provider connection: %w", execErr)
		}
	}

	outRow := tx.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT principal, provider, account, status, opt_in_autonomous, scopes_json,
				connected_at, revoked_at, updated_at, metadata_json
			FROM user_provider_connections WHERE principal = ? AND provider = ?
		`),
		p, prov,
	)
	updated, err := scanProviderConnection(outRow)
	if err != nil {
		return domain.UserProviderConnection{}, fmt.Errorf("fetch provider connection: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return domain.UserProviderConnection{}, fmt.Errorf("commit provider connection: %w", err)
	}
	return updated, nil
}

// RevokeProviderConnection marks a user's provider connection as revoked.
func (s *Store) RevokeProviderConnection(ctx context.Context, principal, provider string) (domain.UserProviderConnection, error) {
	if err := s.checkOpen(); err != nil {
		return domain.UserProviderConnection{}, err
	}
	p := strings.TrimSpace(principal)
	prov := strings.ToLower(strings.TrimSpace(provider))
	nowEpoch := timeToEpoch(s.now())

	res, err := s.db.ExecContext(
		ctx,
		s.rebind(`
			UPDATE user_provider_connections
			SET status = 'revoked', opt_in_autonomous = 0, revoked_at = ?, updated_at = ?
			WHERE principal = ? AND provider = ?
		`),
		nowEpoch, nowEpoch, p, prov,
	)
	if err != nil {
		return domain.UserProviderConnection{}, fmt.Errorf("revoke provider connection: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return domain.UserProviderConnection{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("provider connection %s/%s not found", p, prov))
	}
	row := s.db.QueryRowContext(
		ctx,
		s.rebind(`
			SELECT principal, provider, account, status, opt_in_autonomous, scopes_json,
				connected_at, revoked_at, updated_at, metadata_json
			FROM user_provider_connections WHERE principal = ? AND provider = ?
		`),
		p, prov,
	)
	return scanProviderConnection(row)
}

// ListProviderConnections lists provider connections for principal ordered by provider ASC.
func (s *Store) ListProviderConnections(ctx context.Context, principal string, includeRevoked bool) ([]domain.UserProviderConnection, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	query := `
		SELECT principal, provider, account, status, opt_in_autonomous, scopes_json,
			connected_at, revoked_at, updated_at, metadata_json
		FROM user_provider_connections
		WHERE principal = ?
	`
	if !includeRevoked {
		query += " AND status = 'connected'"
	}
	query += " ORDER BY provider ASC"

	rows, err := s.db.QueryContext(ctx, s.rebind(query), strings.TrimSpace(principal))
	if err != nil {
		return nil, fmt.Errorf("list provider connections: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.UserProviderConnection
	for rows.Next() {
		pc, scanErr := scanProviderConnection(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan provider connection: %w", scanErr)
		}
		out = append(out, pc)
	}
	return out, rows.Err()
}

func scanSession(sc scanner) (domain.Session, error) {
	var sess domain.Session
	var groupsRaw, status, bindingsRaw, grantRaw, metaRaw string
	var nested int
	var lastActEpoch, createdEpoch, updatedEpoch float64
	var hibEpoch, stopEpoch sql.NullFloat64
	err := sc.Scan(
		&sess.ID, &sess.OwnerPrincipal, &sess.OwnerKey, &groupsRaw, &sess.Profile, &sess.WorkClass,
		&status, &sess.WorkspaceURI, &bindingsRaw, &sess.Model, &sess.Provider,
		&nested, &sess.Backend, &sess.WorkerID, &sess.HatchetRunID, &sess.SandboxID, &sess.BrokerURL,
		&sess.ACPSessionID, &sess.CheckpointRef, &grantRaw, &sess.IdleTimeoutSeconds,
		&lastActEpoch, &hibEpoch, &createdEpoch, &updatedEpoch, &stopEpoch, &metaRaw,
	)
	if err != nil {
		return domain.Session{}, err
	}
	sess.OwnerGroups = unmarshalJSONStringSlice(groupsRaw)
	sess.Status = domain.SessionStatus(status)
	sess.WorkspaceBindings = unmarshalJSONMapSlice(bindingsRaw)
	sess.Nested = nested != 0
	sess.CapabilityGrant = unmarshalJSONObj(grantRaw)
	sess.LastActivityAt = epochToTime(lastActEpoch)
	sess.HibernatedAt = nullFloatToTimePtr(hibEpoch)
	sess.CreatedAt = epochToTime(createdEpoch)
	sess.UpdatedAt = epochToTime(updatedEpoch)
	sess.StoppedAt = nullFloatToTimePtr(stopEpoch)
	sess.Metadata = unmarshalJSONObj(metaRaw)
	return sess, nil
}

func scanSessionGrant(sc scanner) (domain.SessionGrant, error) {
	var g domain.SessionGrant
	var kind string
	var expEpoch, createdEpoch float64
	var revEpoch sql.NullFloat64
	err := sc.Scan(
		&g.ID, &g.SessionID, &kind, &g.Target, &g.GrantedBy, &g.Reason,
		&expEpoch, &createdEpoch, &revEpoch,
	)
	if err != nil {
		return domain.SessionGrant{}, err
	}
	g.GrantKind = domain.SessionGrantKind(kind)
	g.ExpiresAt = epochToTime(expEpoch)
	g.CreatedAt = epochToTime(createdEpoch)
	g.RevokedAt = nullFloatToTimePtr(revEpoch)
	return g, nil
}

func scanProviderConnection(sc scanner) (domain.UserProviderConnection, error) {
	var pc domain.UserProviderConnection
	var status, scopesRaw, metaRaw string
	var optIn int
	var connEpoch, updatedEpoch float64
	var revEpoch sql.NullFloat64
	err := sc.Scan(
		&pc.Principal, &pc.Provider, &pc.Account, &status, &optIn, &scopesRaw,
		&connEpoch, &revEpoch, &updatedEpoch, &metaRaw,
	)
	if err != nil {
		return domain.UserProviderConnection{}, err
	}
	pc.Status = domain.ProviderConnectionStatus(status)
	pc.OptInAutonomous = optIn != 0
	pc.Scopes = unmarshalJSONStringSlice(scopesRaw)
	pc.ConnectedAt = epochToTime(connEpoch)
	pc.RevokedAt = nullFloatToTimePtr(revEpoch)
	pc.UpdatedAt = epochToTime(updatedEpoch)
	pc.Metadata = unmarshalJSONObj(metaRaw)
	return pc, nil
}
