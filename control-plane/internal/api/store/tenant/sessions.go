package tenant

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

// InteractiveSessionFilter filters ListSessions results.
type InteractiveSessionFilter struct {
	OwnerPrincipal string
	Status         domain.SessionStatus
	Mode           domain.SessionMode
	WorkstreamID   string
	Profile        string
	Limit          int
}

// InteractiveSessionUpdate specifies partial updates to an interactive session.
type InteractiveSessionUpdate struct {
	Mode               *domain.SessionMode
	WorkstreamID       *string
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

// SessionRepo is the tenant-scoped repository for interactive_sessions,
// interactive_session_grants, and append-only interactive_session_events.
type SessionRepo struct {
	repoBase
}

// CreateSession inserts a new tenant-scoped interactive sandbox session.
func (r *SessionRepo) CreateSession(ctx context.Context, sess domain.Session) (domain.Session, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Session{}, err
	}
	status := sess.Status
	if status == "" {
		status = domain.SessionStatusCreating
	}
	if !domain.IsValidSessionStatus(status) {
		return domain.Session{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid session status %q", status))
	}
	mode := sess.Mode
	if mode == "" {
		mode = domain.SessionModeInteractive
	}
	if !domain.IsValidSessionMode(mode) {
		return domain.Session{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid session mode %q", mode))
	}
	idleTimeout := sess.IdleTimeoutSeconds
	if idleTimeout == 0 {
		idleTimeout = 900
	}
	if idleTimeout <= 0 {
		return domain.Session{}, domain.NewError(domain.ErrCodeValidation, "idle_timeout_seconds must be positive")
	}
	sid := sess.ID.Normalized().String()
	if sid == "" {
		sid = "isess-" + randomHex(6)
	}
	var exists string
	err = r.dbtx.QueryRowContext(ctx, r.rebind("SELECT id FROM interactive_sessions WHERE tenant_id = ? AND id = ?"), tid, sid).Scan(&exists)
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
	nowEpoch := timeToEpoch(r.now())
	var hibernatedAt, stoppedAt any
	if status == domain.SessionStatusHibernated {
		hibernatedAt = nowEpoch
	}
	if status == domain.SessionStatusStopped {
		stoppedAt = nowEpoch
	}

	ownerGroupsJSON, err := marshalJSONSlice(sess.OwnerGroups)
	if err != nil {
		return domain.Session{}, err
	}
	bindingsJSON, err := marshalJSONSlice(sess.WorkspaceBindings)
	if err != nil {
		return domain.Session{}, err
	}
	grantJSON, err := marshalJSONObj(sess.CapabilityGrant)
	if err != nil {
		return domain.Session{}, err
	}
	metaJSON, err := marshalJSONObj(sess.Metadata)
	if err != nil {
		return domain.Session{}, err
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO interactive_sessions (
				tenant_id, id, mode, workstream_id, owner_principal, owner_key, owner_groups_json, profile, workclass,
				status, workspace_uri, workspace_bindings_json, model, provider,
				nested, backend, worker_id, hatchet_run_id, sandbox_id, broker_url,
				acp_session_id, checkpoint_ref, capability_grant_json, idle_timeout_seconds,
				last_activity_at, hibernated_at, created_at, updated_at, stopped_at, metadata_json
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		tid,
		sid,
		string(mode),
		sess.WorkstreamID.Normalized().String(),
		strings.TrimSpace(sess.OwnerPrincipal),
		strings.TrimSpace(sess.OwnerKey),
		ownerGroupsJSON,
		strings.TrimSpace(sess.Profile),
		strings.TrimSpace(sess.WorkClass),
		string(status),
		strings.TrimSpace(sess.WorkspaceURI),
		bindingsJSON,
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
		grantJSON,
		idleTimeout,
		nowEpoch,
		hibernatedAt,
		nowEpoch,
		nowEpoch,
		stoppedAt,
		metaJSON,
	); err != nil {
		return domain.Session{}, fmt.Errorf("insert interactive_session %q: %w", sid, err)
	}
	return r.GetSession(ctx, sid)
}

// GetSession retrieves a tenant-scoped interactive session by ID.
func (r *SessionRepo) GetSession(ctx context.Context, sessionID string) (domain.Session, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Session{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, mode, workstream_id, owner_principal, owner_key, owner_groups_json, profile, workclass,
				status, workspace_uri, workspace_bindings_json, model, provider,
				nested, backend, worker_id, hatchet_run_id, sandbox_id, broker_url,
				acp_session_id, checkpoint_ref, capability_grant_json, idle_timeout_seconds,
				last_activity_at, hibernated_at, created_at, updated_at, stopped_at, metadata_json
			FROM interactive_sessions WHERE tenant_id = ? AND id = ? AND deleted_at IS NULL
		`),
		tid, strings.TrimSpace(sessionID),
	)
	sess, err := scanSession(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Session{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("interactive session %q not found", sessionID))
	}
	return sess, err
}

// ListSessions lists tenant-scoped interactive sessions ordered by updated_at
// DESC, id ASC.
func (r *SessionRepo) ListSessions(ctx context.Context, filter InteractiveSessionFilter) ([]domain.Session, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?", "deleted_at IS NULL"}
	args := []any{tid}
	if p := strings.TrimSpace(filter.OwnerPrincipal); p != "" {
		clauses = append(clauses, "owner_principal = ?")
		args = append(args, p)
	}
	if filter.Status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, string(filter.Status))
	}
	if filter.Mode != "" {
		clauses = append(clauses, "mode = ?")
		args = append(args, string(filter.Mode))
	}
	if ws := strings.TrimSpace(filter.WorkstreamID); ws != "" {
		clauses = append(clauses, "workstream_id = ?")
		args = append(args, ws)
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
		SELECT id, mode, workstream_id, owner_principal, owner_key, owner_groups_json, profile, workclass,
			status, workspace_uri, workspace_bindings_json, model, provider,
			nested, backend, worker_id, hatchet_run_id, sandbox_id, broker_url,
			acp_session_id, checkpoint_ref, capability_grant_json, idle_timeout_seconds,
			last_activity_at, hibernated_at, created_at, updated_at, stopped_at, metadata_json
		FROM interactive_sessions
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY updated_at DESC, id ASC LIMIT ?`
	args = append(args, limit)

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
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

// UpdateSession applies partial updates to a tenant-scoped interactive session.
func (r *SessionRepo) UpdateSession(ctx context.Context, sessionID string, patch InteractiveSessionUpdate) (domain.Session, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.Session{}, err
	}
	existing, err := r.GetSession(ctx, sessionID)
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
	nextMode := existing.Mode
	if nextMode == "" {
		nextMode = domain.SessionModeInteractive
	}
	if patch.Mode != nil {
		if !domain.IsValidSessionMode(*patch.Mode) {
			return domain.Session{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid session mode %q", *patch.Mode))
		}
		nextMode = *patch.Mode
	}

	now := r.now()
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
	case domain.SessionStatusCreating, domain.SessionStatusResuming, domain.SessionStatusFailed:
		// Preserve existing hibernated/stopped timestamps for other transitions.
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

	grantJSON, err := marshalJSONObj(grant)
	if err != nil {
		return domain.Session{}, err
	}
	mergedMetaJSON, err := marshalJSONObj(mergedMeta)
	if err != nil {
		return domain.Session{}, err
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE interactive_sessions
			SET mode = ?, workstream_id = ?, status = ?, model = ?, provider = ?, backend = ?, worker_id = ?,
				hatchet_run_id = ?, sandbox_id = ?, broker_url = ?, acp_session_id = ?,
				checkpoint_ref = ?, capability_grant_json = ?, idle_timeout_seconds = ?,
				last_activity_at = ?, hibernated_at = ?, updated_at = ?, stopped_at = ?,
				metadata_json = ?
			WHERE tenant_id = ? AND id = ?
		`),
		string(nextMode),
		applyStr(existing.WorkstreamID.String(), patch.WorkstreamID),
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
		grantJSON,
		nextIdle,
		timeToEpoch(lastActivity),
		nullableTimeToEpoch(hibernatedAt),
		timeToEpoch(now),
		nullableTimeToEpoch(stoppedAt),
		mergedMetaJSON,
		tid,
		existing.ID,
	); err != nil {
		return domain.Session{}, fmt.Errorf("update interactive_session %q: %w", existing.ID, err)
	}

	return r.GetSession(ctx, existing.ID.String())
}

// DeleteSession soft-deletes a tenant-scoped interactive session and revokes
// its grants while preserving append-only interactive_session_events immutably.
func (r *SessionRepo) DeleteSession(ctx context.Context, sessionID string) (bool, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return false, err
	}
	sid := strings.TrimSpace(sessionID)

	if _, err := r.dbtx.ExecContext(ctx, r.rebind("DELETE FROM interactive_session_grants WHERE tenant_id = ? AND session_id = ?"), tid, sid); err != nil {
		return false, fmt.Errorf("delete session grants: %w", err)
	}
	nowEpoch := timeToEpoch(r.now())
	res, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE interactive_sessions
			SET status = 'stopped', stopped_at = COALESCE(stopped_at, ?), updated_at = ?, deleted_at = ?
			WHERE tenant_id = ? AND id = ? AND deleted_at IS NULL
		`),
		nowEpoch, nowEpoch, nowEpoch, tid, sid,
	)
	if err != nil {
		return false, fmt.Errorf("delete session: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ListIdleSessions returns running sessions within the bound tenant whose idle
// timeout has elapsed at now.
func (r *SessionRepo) ListIdleSessions(ctx context.Context, now time.Time) ([]domain.Session, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = r.now()
	}
	rows, err := r.dbtx.QueryContext(
		ctx,
		r.rebind(`
			SELECT id, mode, workstream_id, owner_principal, owner_key, owner_groups_json, profile, workclass,
				status, workspace_uri, workspace_bindings_json, model, provider,
				nested, backend, worker_id, hatchet_run_id, sandbox_id, broker_url,
				acp_session_id, checkpoint_ref, capability_grant_json, idle_timeout_seconds,
				last_activity_at, hibernated_at, created_at, updated_at, stopped_at, metadata_json
			FROM interactive_sessions
			WHERE tenant_id = ? AND deleted_at IS NULL AND status = 'running' AND (? - last_activity_at) >= idle_timeout_seconds
			ORDER BY last_activity_at ASC, id ASC
		`),
		tid, timeToEpoch(now),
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

// RecordSessionGrant persists a time-bounded capability or path grant on a
// tenant-scoped session.
func (r *SessionRepo) RecordSessionGrant(ctx context.Context, grant domain.SessionGrant) (domain.SessionGrant, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.SessionGrant{}, err
	}
	if !domain.IsValidSessionGrantKind(grant.GrantKind) {
		return domain.SessionGrant{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid grant_kind %q", grant.GrantKind))
	}
	target := strings.TrimSpace(grant.Target)
	if target == "" {
		return domain.SessionGrant{}, domain.NewError(domain.ErrCodeValidation, "grant target is required")
	}
	sid := grant.SessionID.Normalized().String()
	if _, err := r.GetSession(ctx, sid); err != nil {
		return domain.SessionGrant{}, err
	}
	gid := strings.TrimSpace(grant.ID)
	if gid == "" {
		gid = "grant-" + randomHex(6)
	}
	now := r.now()
	expiresAt := grant.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = now.Add(15 * time.Minute)
	}
	if !expiresAt.After(now) {
		return domain.SessionGrant{}, domain.NewError(domain.ErrCodeValidation, "grant expires_at must be in the future")
	}

	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO interactive_session_grants
				(tenant_id, id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
		`),
		tid, gid, sid, string(grant.GrantKind), target, strings.TrimSpace(grant.GrantedBy),
		strings.TrimSpace(grant.Reason), timeToEpoch(expiresAt), timeToEpoch(now),
	); err != nil {
		return domain.SessionGrant{}, fmt.Errorf("insert session grant %q: %w", gid, err)
	}

	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at
			FROM interactive_session_grants WHERE tenant_id = ? AND id = ?
		`),
		tid, gid,
	)
	return scanSessionGrant(row)
}

// ListSessionGrants lists tenant-scoped grants attached to sessionID.
func (r *SessionRepo) ListSessionGrants(ctx context.Context, sessionID string, activeOnly bool, now time.Time) ([]domain.SessionGrant, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = r.now()
	}
	var rows *sql.Rows
	if activeOnly {
		rows, err = r.dbtx.QueryContext(
			ctx,
			r.rebind(`
				SELECT id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at
				FROM interactive_session_grants
				WHERE tenant_id = ? AND session_id = ? AND revoked_at IS NULL AND expires_at > ?
				ORDER BY created_at ASC, id ASC
			`),
			tid, strings.TrimSpace(sessionID), timeToEpoch(now),
		)
	} else {
		rows, err = r.dbtx.QueryContext(
			ctx,
			r.rebind(`
				SELECT id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at
				FROM interactive_session_grants
				WHERE tenant_id = ? AND session_id = ?
				ORDER BY created_at ASC, id ASC
			`),
			tid, strings.TrimSpace(sessionID),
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

// AppendSessionEvent appends an ordered lifecycle event for sessionID within
// the bound tenant.
func (r *SessionRepo) AppendSessionEvent(ctx context.Context, sessionID, eventType string, payload map[string]any) (domain.SessionEvent, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.SessionEvent{}, err
	}
	sid := strings.TrimSpace(sessionID)
	et := strings.TrimSpace(eventType)
	if sid == "" || et == "" {
		return domain.SessionEvent{}, domain.NewError(domain.ErrCodeValidation, "session_id and event_type are required")
	}
	payloadJSON, err := marshalJSONObj(payload)
	if err != nil {
		return domain.SessionEvent{}, err
	}
	now := r.now()
	var seq int64
	if err := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			INSERT INTO interactive_session_events (tenant_id, session_id, event_type, payload_json, created_at)
			VALUES (?, ?, ?, ?, ?)
			RETURNING seq
		`),
		tid, sid, et, payloadJSON, timeToEpoch(now),
	).Scan(&seq); err != nil {
		return domain.SessionEvent{}, fmt.Errorf("append session event: %w", err)
	}
	decodedPayload, err := unmarshalJSONObj(payloadJSON)
	if err != nil {
		return domain.SessionEvent{}, fmt.Errorf("decode session event payload: %w", err)
	}
	return domain.SessionEvent{
		Seq:       seq,
		SessionID: domain.SessionID(sid),
		EventType: et,
		Payload:   decodedPayload,
		CreatedAt: now,
	}, nil
}

// ListSessionEvents lists tenant-scoped session events with seq > afterSeq
// ordered by seq ASC.
func (r *SessionRepo) ListSessionEvents(ctx context.Context, sessionID string, afterSeq int64, limit int) ([]domain.SessionEvent, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 2000 {
		limit = 500
	}
	rows, err := r.dbtx.QueryContext(
		ctx,
		r.rebind(`
			SELECT seq, session_id, event_type, payload_json, created_at
			FROM interactive_session_events
			WHERE tenant_id = ? AND session_id = ? AND seq > ?
			ORDER BY seq ASC
			LIMIT ?
		`),
		tid, strings.TrimSpace(sessionID), afterSeq, limit,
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
		decodedPayload, uErr := unmarshalJSONObj(payloadRaw)
		if uErr != nil {
			return nil, fmt.Errorf("decode session event payload: %w", uErr)
		}
		ev.Payload = decodedPayload
		ev.CreatedAt = epochToTime(createdEpoch)
		out = append(out, ev)
	}
	return out, rows.Err()
}

func scanSession(sc scanner) (domain.Session, error) {
	var sess domain.Session
	var mode, groupsRaw, status, bindingsRaw, grantRaw, metaRaw string
	var nested int
	var lastActEpoch, createdEpoch, updatedEpoch float64
	var hibEpoch, stopEpoch sql.NullFloat64
	err := sc.Scan(
		&sess.ID, &mode, &sess.WorkstreamID, &sess.OwnerPrincipal, &sess.OwnerKey, &groupsRaw, &sess.Profile, &sess.WorkClass,
		&status, &sess.WorkspaceURI, &bindingsRaw, &sess.Model, &sess.Provider,
		&nested, &sess.Backend, &sess.WorkerID, &sess.HatchetRunID, &sess.SandboxID, &sess.BrokerURL,
		&sess.ACPSessionID, &sess.CheckpointRef, &grantRaw, &sess.IdleTimeoutSeconds,
		&lastActEpoch, &hibEpoch, &createdEpoch, &updatedEpoch, &stopEpoch, &metaRaw,
	)
	if err != nil {
		return domain.Session{}, err
	}
	sess.Mode = domain.SessionMode(strings.TrimSpace(mode))
	if sess.Mode == "" {
		sess.Mode = domain.SessionModeInteractive
	}
	ownerGroups, err := unmarshalJSONStringSlice(groupsRaw)
	if err != nil {
		return domain.Session{}, fmt.Errorf("decode session owner_groups: %w", err)
	}
	bindings, err := unmarshalJSONMapSlice(bindingsRaw)
	if err != nil {
		return domain.Session{}, fmt.Errorf("decode session workspace_bindings: %w", err)
	}
	capGrant, err := unmarshalJSONObj(grantRaw)
	if err != nil {
		return domain.Session{}, fmt.Errorf("decode session capability_grant: %w", err)
	}
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.Session{}, fmt.Errorf("decode session metadata: %w", err)
	}
	sess.OwnerGroups = ownerGroups
	sess.Status = domain.SessionStatus(status)
	sess.WorkspaceBindings = bindings
	sess.Nested = nested != 0
	sess.CapabilityGrant = capGrant
	sess.LastActivityAt = epochToTime(lastActEpoch)
	sess.HibernatedAt = nullFloatToTimePtr(hibEpoch)
	sess.CreatedAt = epochToTime(createdEpoch)
	sess.UpdatedAt = epochToTime(updatedEpoch)
	sess.StoppedAt = nullFloatToTimePtr(stopEpoch)
	sess.Metadata = meta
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
