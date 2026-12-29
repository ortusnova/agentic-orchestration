package service

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// InteractiveSessionServiceConfig configures an InteractiveSessionService.
type InteractiveSessionServiceConfig struct {
	Store       store.TenantTxRunner
	Escalations store.TenantTxRunner // optional; defaults to Store when nil
	SystemStore SystemStore          // optional; auto-detected from Store.(SystemStore) when nil
	Memberships *AuthMembershipService
	Logger      *slog.Logger
}

// InteractiveSessionService is the transport-agnostic, DI-injectable core
// domain service governing durable interactive sandbox session CRUD, lifecycle
// transitions, broker/lease persistence, capability grant persistence,
// append-only session events, runtime escalations, and idle-session reaper
// sweeps.
type InteractiveSessionService struct {
	store       store.TenantTxRunner
	escalations store.TenantTxRunner
	memberships *AuthMembershipService
	log         *slog.Logger
}

// NewInteractiveSessionService constructs an InteractiveSessionService backed
// by cfg.
func NewInteractiveSessionService(cfg InteractiveSessionServiceConfig) *InteractiveSessionService {
	esc := cfg.Escalations
	if esc == nil {
		esc = cfg.Store
	}
	memberships := cfg.Memberships
	if memberships == nil {
		sys := cfg.SystemStore
		if sys == nil {
			if ss, ok := cfg.Store.(SystemStore); ok {
				sys = ss
			}
		}
		memberships = NewAuthMembershipService(sys)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &InteractiveSessionService{
		store:       cfg.Store,
		escalations: esc,
		memberships: memberships,
		log:         log,
	}
}

func (s *InteractiveSessionService) checkStore() error {
	if s == nil || s.store == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "interactive session store not configured")
	}
	return nil
}

func (s *InteractiveSessionService) checkTenantStore(tenantID domain.TenantID) (domain.TenantID, error) {
	if err := s.checkStore(); err != nil {
		return "", err
	}
	cleanTID := tenantID.Normalized()
	if err := cleanTID.Validate(); err != nil {
		return "", err
	}
	return cleanTID, nil
}

// HasSystemStore reports whether global tenant enumeration is available for
// multi-tenant idle-session reaper sweeps.
func (s *InteractiveSessionService) HasSystemStore() bool {
	return s != nil && s.memberships != nil && s.memberships.Configured()
}

// ListActiveTenantIDs returns all active tenant IDs via AuthMembershipService.
func (s *InteractiveSessionService) ListActiveTenantIDs(ctx context.Context) ([]domain.TenantID, error) {
	if !s.HasSystemStore() {
		return nil, domain.NewError(domain.ErrCodeStoreClosed, "tenant membership store is not configured")
	}
	return s.memberships.ListActiveTenantIDs(ctx)
}

// GetSession fetches one tenant-scoped interactive session by ID.
func (s *InteractiveSessionService) GetSession(ctx context.Context, tenantID domain.TenantID, sessionID string) (domain.Session, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, err
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return domain.Session{}, domain.NewError(domain.ErrCodeValidation, "session_id is required")
	}
	var sess domain.Session
	if err := s.store.Read(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		sess, err = repos.Sessions.GetSession(ctx, sid)
		return err
	}); err != nil {
		return domain.Session{}, err
	}
	return sess, nil
}

// ListSessions lists tenant-scoped interactive sessions matching filter.
func (s *InteractiveSessionService) ListSessions(ctx context.Context, tenantID domain.TenantID, filter store.InteractiveSessionFilter) ([]domain.Session, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return nil, err
	}
	var rows []domain.Session
	if err := s.store.Read(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		rows, err = repos.Sessions.ListSessions(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return rows, nil
}

// CreateSession inserts a new tenant-scoped interactive session row.
func (s *InteractiveSessionService) CreateSession(ctx context.Context, tenantID domain.TenantID, sess domain.Session) (domain.Session, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, err
	}
	var created domain.Session
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		created, err = repos.Sessions.CreateSession(ctx, sess)
		return err
	}); err != nil {
		return domain.Session{}, err
	}
	return created, nil
}

// DeleteSession deletes a tenant-scoped session, its grants, and its events.
func (s *InteractiveSessionService) DeleteSession(ctx context.Context, tenantID domain.TenantID, sessionID string) (bool, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return false, err
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return false, domain.NewError(domain.ErrCodeValidation, "session_id is required")
	}
	var deleted bool
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		deleted, err = repos.Sessions.DeleteSession(ctx, sid)
		return err
	}); err != nil {
		return false, err
	}
	return deleted, nil
}

// SessionStartFinalizeInput carries lease-handle fields to merge into a newly
// created session without clobbering concurrent worker broker callbacks.
type SessionStartFinalizeInput struct {
	BaseMetadata map[string]any
	WarmPool     bool
	Backend      string
	WorkerID     string
	HatchetRunID string
	SandboxID    string
	BrokerURL    string
	ACPSessionID string
	SessionMode  string
}

// FinalizeSessionStart atomically merges lease handle fields (preserving any
// Backend/WorkerID/SandboxID/BrokerURL already registered by an in-flight
// worker callback), transitions status to running, and appends the initial
// "state" session event.
func (s *InteractiveSessionService) FinalizeSessionStart(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID string,
	in SessionStartFinalizeInput,
) (domain.Session, domain.SessionEvent, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, domain.SessionEvent{}, err
	}
	sid := strings.TrimSpace(sessionID)
	var (
		updated domain.Session
		stateEv domain.SessionEvent
	)
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		cur, curErr := repos.Sessions.GetSession(ctx, sid)
		mergedMeta := make(map[string]any, len(in.BaseMetadata)+1)
		maps.Copy(mergedMeta, in.BaseMetadata)
		if curErr == nil && len(cur.Metadata) > 0 {
			maps.Copy(mergedMeta, cur.Metadata)
		}
		mergedMeta["warm_pool"] = in.WarmPool

		runningStatus := domain.SessionStatusRunning
		patch := store.InteractiveSessionUpdate{
			Status:   &runningStatus,
			Metadata: mergedMeta,
		}
		if in.Backend != "" && (curErr != nil || cur.Backend == "") {
			b := in.Backend
			patch.Backend = &b
		}
		if in.WorkerID != "" && (curErr != nil || cur.WorkerID == "") {
			w := in.WorkerID
			patch.WorkerID = &w
		}
		if in.HatchetRunID != "" {
			r := in.HatchetRunID
			patch.HatchetRunID = &r
		}
		if in.SandboxID != "" && (curErr != nil || cur.SandboxID == "") {
			sb := in.SandboxID
			patch.SandboxID = &sb
		}
		if in.BrokerURL != "" && (curErr != nil || cur.BrokerURL == "") {
			bu := in.BrokerURL
			patch.BrokerURL = &bu
		}
		if acpID := strings.TrimSpace(in.ACPSessionID); acpID != "" {
			patch.ACPSessionID = &acpID
		}
		var updErr error
		updated, updErr = repos.Sessions.UpdateSession(ctx, sid, patch)
		if updErr != nil {
			return updErr
		}
		var evErr error
		stateEv, evErr = repos.Sessions.AppendSessionEvent(ctx, sid, "state", map[string]any{
			"type":        "state",
			"floor":       "human",
			"sessionId":   updated.ACPSessionID,
			"sessionMode": in.SessionMode,
			"status":      string(updated.Status),
			"backend":     updated.Backend,
			"workerId":    updated.WorkerID,
		})
		if evErr != nil {
			s.log.Warn("interactive session failed to append initial state event",
				slog.String("session_id", sid),
				slog.String("error", evErr.Error()),
			)
		}
		return nil
	}); err != nil {
		return domain.Session{}, domain.SessionEvent{}, err
	}
	return updated, stateEv, nil
}

// SessionCheckpointInput configures a checkpoint/hibernation persistence update.
type SessionCheckpointInput struct {
	NextStatus    domain.SessionStatus
	CheckpointRef string
	Hibernate     bool
}

// RecordCheckpoint updates session checkpoint/hibernation state and appends a
// "checkpoint" event atomically.
func (s *InteractiveSessionService) RecordCheckpoint(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID string,
	in SessionCheckpointInput,
) (domain.Session, domain.SessionEvent, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, domain.SessionEvent{}, err
	}
	sid := strings.TrimSpace(sessionID)
	nextStatus := in.NextStatus
	ckptRef := in.CheckpointRef
	patch := store.InteractiveSessionUpdate{
		Status:        &nextStatus,
		CheckpointRef: &ckptRef,
		TouchActivity: !in.Hibernate,
	}
	if nextStatus == domain.SessionStatusHibernated {
		empty := ""
		patch.SandboxID = &empty
		patch.BrokerURL = &empty
	}
	var (
		updated domain.Session
		ckptEv  domain.SessionEvent
	)
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sid, patch)
		if txErr != nil {
			return txErr
		}
		var evErr error
		ckptEv, evErr = repos.Sessions.AppendSessionEvent(ctx, sid, "checkpoint", map[string]any{
			"type":          "checkpoint",
			"sessionId":     updated.ACPSessionID,
			"checkpointRef": ckptRef,
			"hibernated":    nextStatus == domain.SessionStatusHibernated,
			"status":        string(nextStatus),
		})
		if evErr != nil {
			s.log.Warn("interactive session failed to append checkpoint event",
				slog.String("session_id", sid),
				slog.String("error", evErr.Error()),
			)
		}
		return nil
	}); err != nil {
		return domain.Session{}, domain.SessionEvent{}, err
	}
	return updated, ckptEv, nil
}

// MarkSessionResuming transitions a session's status to resuming.
func (s *InteractiveSessionService) MarkSessionResuming(ctx context.Context, tenantID domain.TenantID, sessionID string) error {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return err
	}
	resuming := domain.SessionStatusResuming
	return s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		_, err := repos.Sessions.UpdateSession(ctx, strings.TrimSpace(sessionID), store.InteractiveSessionUpdate{
			Status: &resuming,
		})
		return err
	})
}

// RevertSessionHibernated transitions a session back to hibernated after a
// failed resume attempt.
func (s *InteractiveSessionService) RevertSessionHibernated(ctx context.Context, tenantID domain.TenantID, sessionID string) error {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return err
	}
	hib := domain.SessionStatusHibernated
	return s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		_, err := repos.Sessions.UpdateSession(ctx, strings.TrimSpace(sessionID), store.InteractiveSessionUpdate{
			Status: &hib,
		})
		return err
	})
}

// SessionResumeInput carries resumed lease fields to persist when a session
// transitions back to running.
type SessionResumeInput struct {
	Backend       string
	WorkerID      string
	HatchetRunID  string
	SandboxID     string
	BrokerURL     string
	CheckpointRef string
}

// RecordSessionResumed atomically marks a session running with its new lease
// handle fields and appends a "resumed" event.
func (s *InteractiveSessionService) RecordSessionResumed(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID string,
	in SessionResumeInput,
) (domain.Session, domain.SessionEvent, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, domain.SessionEvent{}, err
	}
	sid := strings.TrimSpace(sessionID)
	running := domain.SessionStatusRunning
	backend := in.Backend
	workerID := in.WorkerID
	runID := in.HatchetRunID
	sandboxID := in.SandboxID
	brokerURL := in.BrokerURL
	var (
		updated  domain.Session
		resumeEv domain.SessionEvent
	)
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sid, store.InteractiveSessionUpdate{
			Status:        &running,
			Backend:       &backend,
			WorkerID:      &workerID,
			HatchetRunID:  &runID,
			SandboxID:     &sandboxID,
			BrokerURL:     &brokerURL,
			TouchActivity: true,
			Metadata:      map[string]any{"resumed_from": in.CheckpointRef},
		})
		if txErr != nil {
			return txErr
		}
		var evErr error
		resumeEv, evErr = repos.Sessions.AppendSessionEvent(ctx, sid, "resumed", map[string]any{
			"type":          "resumed",
			"sessionId":     updated.ACPSessionID,
			"checkpointRef": in.CheckpointRef,
			"backend":       updated.Backend,
			"workerId":      updated.WorkerID,
			"status":        string(updated.Status),
		})
		if evErr != nil {
			s.log.Warn("interactive session failed to append resumed event",
				slog.String("session_id", sid),
				slog.String("error", evErr.Error()),
			)
		}
		return nil
	}); err != nil {
		return domain.Session{}, domain.SessionEvent{}, err
	}
	return updated, resumeEv, nil
}

// RecordSessionStopped atomically marks a session stopped, clears ephemeral
// sandbox/broker handles, and appends an "ended" event.
func (s *InteractiveSessionService) RecordSessionStopped(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID, checkpointRef, reason string,
) (domain.Session, domain.SessionEvent, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, domain.SessionEvent{}, err
	}
	sid := strings.TrimSpace(sessionID)
	stopped := domain.SessionStatusStopped
	empty := ""
	ckpt := checkpointRef
	var (
		updated domain.Session
		endedEv domain.SessionEvent
	)
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sid, store.InteractiveSessionUpdate{
			Status:        &stopped,
			CheckpointRef: &ckpt,
			SandboxID:     &empty,
			BrokerURL:     &empty,
			Metadata:      map[string]any{"stop_reason": reason},
		})
		if txErr != nil {
			return txErr
		}
		var evErr error
		endedEv, evErr = repos.Sessions.AppendSessionEvent(ctx, sid, "ended", map[string]any{
			"type":          "ended",
			"sessionId":     updated.ACPSessionID,
			"status":        string(updated.Status),
			"checkpointRef": ckpt,
			"reason":        reason,
		})
		if evErr != nil {
			s.log.Warn("interactive session failed to append ended event",
				slog.String("session_id", sid),
				slog.String("error", evErr.Error()),
			)
		}
		return nil
	}); err != nil {
		return domain.Session{}, domain.SessionEvent{}, err
	}
	return updated, endedEv, nil
}

// TouchActivity updates a session's last_activity_at timestamp.
func (s *InteractiveSessionService) TouchActivity(ctx context.Context, tenantID domain.TenantID, sessionID string) (domain.Session, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, err
	}
	var updated domain.Session
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		updated, err = repos.Sessions.UpdateSession(ctx, strings.TrimSpace(sessionID), store.InteractiveSessionUpdate{
			TouchActivity: true,
		})
		return err
	}); err != nil {
		return domain.Session{}, err
	}
	return updated, nil
}

// TouchActivityAndAppendEvent atomically touches last_activity_at and appends
// one ordered session event.
func (s *InteractiveSessionService) TouchActivityAndAppendEvent(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID, eventType string,
	payload map[string]any,
) (domain.SessionEvent, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.SessionEvent{}, err
	}
	sid := strings.TrimSpace(sessionID)
	var ev domain.SessionEvent
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		if _, err := repos.Sessions.UpdateSession(ctx, sid, store.InteractiveSessionUpdate{
			TouchActivity: true,
		}); err != nil {
			return err
		}
		var err error
		ev, err = repos.Sessions.AppendSessionEvent(ctx, sid, eventType, payload)
		return err
	}); err != nil {
		return domain.SessionEvent{}, err
	}
	return ev, nil
}

// BrokerCallbackInput captures sanitized broker/worker lease callback fields.
// Ephemeral viewer tokens are never persisted; only HasViewerToken is recorded
// in metadata.
type BrokerCallbackInput struct {
	BrokerURL      string
	WorkerID       string
	SandboxID      string
	Backend        string
	CheckpointRef  string
	WorkstreamID   string
	Reason         string
	State          string
	HasViewerToken bool
}

// BrokerCallbackOutcome reports the updated session, emitted broker event, and
// whether the caller should evict any in-memory ephemeral viewer token.
type BrokerCallbackOutcome struct {
	Session          domain.Session
	Event            domain.SessionEvent
	ClearViewerToken bool
}

// RecordBrokerCallback atomically applies a broker/worker lease callback update
// (validating session status transitions via domain.CanTransitionSessionStatus)
// and appends a "broker" session event.
func (s *InteractiveSessionService) RecordBrokerCallback(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID string,
	in BrokerCallbackInput,
) (BrokerCallbackOutcome, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return BrokerCallbackOutcome{}, err
	}
	sid := strings.TrimSpace(sessionID)
	state := strings.ToLower(strings.TrimSpace(in.State))
	var out BrokerCallbackOutcome
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		sess, getErr := repos.Sessions.GetSession(ctx, sid)
		if getErr != nil {
			return getErr
		}
		patch := store.InteractiveSessionUpdate{
			TouchActivity: true,
			Metadata:      map[string]any{},
		}
		if in.BrokerURL != "" {
			bu := in.BrokerURL
			patch.BrokerURL = &bu
		}
		if w := strings.TrimSpace(in.WorkerID); w != "" {
			patch.WorkerID = &w
		}
		if sb := strings.TrimSpace(in.SandboxID); sb != "" {
			patch.SandboxID = &sb
		}
		if b := strings.TrimSpace(in.Backend); b != "" {
			patch.Backend = &b
		}
		if ckpt := strings.TrimSpace(in.CheckpointRef); ckpt != "" {
			patch.CheckpointRef = &ckpt
		}
		if wsID := strings.TrimSpace(in.WorkstreamID); wsID != "" {
			patch.Metadata["workstream_id"] = wsID
		}
		if in.HasViewerToken {
			// Record only presence in persistence metadata; keep ephemeral viewer token strictly in memory.
			patch.Metadata["viewer_token_configured"] = true
		}
		if reason := strings.TrimSpace(in.Reason); reason != "" {
			patch.Metadata["lease_reason"] = reason
		}
		switch state {
		case "running", "hibernated", "stopped", "failed":
			target := domain.SessionStatus(state)
			if domain.CanTransitionSessionStatus(sess.Status, target) {
				patch.Status = &target
				if target == domain.SessionStatusHibernated || target == domain.SessionStatusStopped || target == domain.SessionStatusFailed {
					out.ClearViewerToken = true
					if target != domain.SessionStatusFailed {
						empty := ""
						patch.SandboxID = &empty
						patch.BrokerURL = &empty
					}
				}
			}
		}
		var updErr error
		out.Session, updErr = repos.Sessions.UpdateSession(ctx, sess.ID.String(), patch)
		if updErr != nil {
			return updErr
		}
		evState := state
		if evState == "" {
			evState = string(out.Session.Status)
		}
		var evErr error
		out.Event, evErr = repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "broker", map[string]any{
			"type":          "broker",
			"sessionId":     out.Session.ACPSessionID,
			"workerId":      out.Session.WorkerID,
			"sandboxId":     out.Session.SandboxID,
			"backend":       out.Session.Backend,
			"brokerUrl":     out.Session.BrokerURL,
			"checkpointRef": out.Session.CheckpointRef,
			"state":         evState,
		})
		if evErr != nil {
			s.log.Warn("interactive session failed to append broker event",
				slog.String("session_id", sess.ID.String()),
				slog.String("error", evErr.Error()),
			)
		}
		return nil
	}); err != nil {
		return BrokerCallbackOutcome{}, err
	}
	return out, nil
}

// RecordSessionGrantInput carries parameters for recording a runtime session
// grant and appending the corresponding ordered event.
type RecordSessionGrantInput struct {
	SessionID    domain.SessionID
	ACPSessionID string
	GrantKind    domain.SessionGrantKind
	Target       string
	GrantedBy    string
	Reason       string
	Now          time.Time
	ExpiresAt    time.Time
	// FormatGrantEvent optionally formats the persisted grant for the "grant"
	// event payload; defaults to a canonical snake_case map matching GrantDTO.
	FormatGrantEvent func(domain.SessionGrant) any
}

// RecordSessionGrantOutcome returns the recorded grant, current active grants,
// and emitted "grant" event.
type RecordSessionGrantOutcome struct {
	Grant        domain.SessionGrant
	ActiveGrants []domain.SessionGrant
	Event        domain.SessionEvent
}

// RecordGrant atomically persists a time-bounded session grant, lists active
// grants as of in.Now, and appends a "grant" event.
func (s *InteractiveSessionService) RecordGrant(
	ctx context.Context,
	tenantID domain.TenantID,
	in RecordSessionGrantInput,
) (RecordSessionGrantOutcome, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return RecordSessionGrantOutcome{}, err
	}
	sid := in.SessionID.String()
	var out RecordSessionGrantOutcome
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var txErr error
		out.Grant, txErr = repos.Sessions.RecordSessionGrant(ctx, domain.SessionGrant{
			SessionID: in.SessionID,
			GrantKind: in.GrantKind,
			Target:    strings.TrimSpace(in.Target),
			GrantedBy: in.GrantedBy,
			Reason:    strings.TrimSpace(in.Reason),
			ExpiresAt: in.ExpiresAt,
		})
		if txErr != nil {
			return txErr
		}
		out.ActiveGrants, txErr = repos.Sessions.ListSessionGrants(ctx, sid, true, in.Now)
		if txErr != nil {
			return txErr
		}
		var grantPayload any
		if in.FormatGrantEvent != nil {
			grantPayload = in.FormatGrantEvent(out.Grant)
		} else {
			grantPayload = defaultGrantEventPayload(out.Grant)
		}
		var evErr error
		out.Event, evErr = repos.Sessions.AppendSessionEvent(ctx, sid, "grant", map[string]any{
			"type":      "grant",
			"sessionId": in.ACPSessionID,
			"grant":     grantPayload,
		})
		if evErr != nil {
			s.log.Warn("interactive session failed to append grant event",
				slog.String("session_id", sid),
				slog.String("error", evErr.Error()),
			)
		}
		return nil
	}); err != nil {
		return RecordSessionGrantOutcome{}, err
	}
	return out, nil
}

func defaultGrantEventPayload(g domain.SessionGrant) map[string]any {
	var revokedAt *float64
	if g.RevokedAt != nil && !g.RevokedAt.IsZero() {
		v := float64(g.RevokedAt.UTC().UnixNano()) / 1e9
		revokedAt = &v
	}
	var expiresAt, createdAt float64
	if !g.ExpiresAt.IsZero() {
		expiresAt = float64(g.ExpiresAt.UTC().UnixNano()) / 1e9
	}
	if !g.CreatedAt.IsZero() {
		createdAt = float64(g.CreatedAt.UTC().UnixNano()) / 1e9
	}
	return map[string]any{
		"id":         g.ID,
		"session_id": g.SessionID.String(),
		"grant_kind": string(g.GrantKind),
		"target":     g.Target,
		"granted_by": g.GrantedBy,
		"reason":     g.Reason,
		"expires_at": expiresAt,
		"created_at": createdAt,
		"revoked_at": revokedAt,
	}
}

// ListActiveGrants returns non-revoked, non-expired grants for sessionID as of now.
func (s *InteractiveSessionService) ListActiveGrants(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID string,
	now time.Time,
) ([]domain.SessionGrant, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return nil, err
	}
	var grants []domain.SessionGrant
	if err := s.store.Read(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		grants, err = repos.Sessions.ListSessionGrants(ctx, strings.TrimSpace(sessionID), true, now)
		return err
	}); err != nil {
		return nil, err
	}
	return grants, nil
}

// UpdateSessionModel updates a session's model and provider and touches activity.
func (s *InteractiveSessionService) UpdateSessionModel(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID, model, provider string,
) (domain.Session, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, err
	}
	m := model
	p := provider
	var updated domain.Session
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		updated, err = repos.Sessions.UpdateSession(ctx, strings.TrimSpace(sessionID), store.InteractiveSessionUpdate{
			Model:         &m,
			Provider:      &p,
			TouchActivity: true,
		})
		return err
	}); err != nil {
		return domain.Session{}, err
	}
	return updated, nil
}

// UpdateSessionIdleTimeout updates a session's idle_timeout_seconds and touches activity.
func (s *InteractiveSessionService) UpdateSessionIdleTimeout(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID string,
	idleTimeoutSeconds int,
) (domain.Session, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, err
	}
	secs := idleTimeoutSeconds
	var updated domain.Session
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		updated, err = repos.Sessions.UpdateSession(ctx, strings.TrimSpace(sessionID), store.InteractiveSessionUpdate{
			IdleTimeoutSeconds: &secs,
			TouchActivity:      true,
		})
		return err
	}); err != nil {
		return domain.Session{}, err
	}
	return updated, nil
}

// UpdateSessionMetadata merges metadata keys into sessionID and touches activity.
func (s *InteractiveSessionService) UpdateSessionMetadata(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID string,
	metadata map[string]any,
) (domain.Session, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, err
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return domain.Session{}, domain.NewError(domain.ErrCodeValidation, "session_id is required")
	}
	if len(metadata) == 0 {
		return s.GetSession(ctx, cleanTID, sid)
	}
	var updated domain.Session
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		updated, err = repos.Sessions.UpdateSession(ctx, sid, store.InteractiveSessionUpdate{
			Metadata:      maps.Clone(metadata),
			TouchActivity: true,
		})
		return err
	}); err != nil {
		return domain.Session{}, err
	}
	return updated, nil
}

// PermissionDecisionInput captures an authenticated principal's audited
// decision on an interactive ACP session/request_permission prompt.
type PermissionDecisionInput struct {
	SessionID  string
	RequestID  string
	Outcome    string // "selected" or "cancelled"
	OptionID   string
	OptionKind string // e.g. "allow_once", "allow_always", "reject_once", "reject_always"
	ToolTitle  string
	ToolKind   string
	Source     string // e.g. "acp_ws", "session_commands"
	Principal  domain.Principal
	Now        time.Time
}

// PermissionDecisionOutcome returns the immutable approval_audit row and
// ordered permission_resolved session event committed atomically.
type PermissionDecisionOutcome struct {
	Session  domain.Session
	Approval domain.ApprovalRecord
	Event    domain.SessionEvent
}

// RecordPermissionDecision atomically verifies session existence in tenantID,
// touches session activity, appends an immutable ApprovalRecord in
// approval_audit, and appends an ordered permission_resolved session event.
func (s *InteractiveSessionService) RecordPermissionDecision(
	ctx context.Context,
	tenantID domain.TenantID,
	in PermissionDecisionInput,
) (PermissionDecisionOutcome, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return PermissionDecisionOutcome{}, err
	}
	if !in.Principal.IsAuthenticated() {
		return PermissionDecisionOutcome{}, domain.NewError(domain.ErrCodeUnauthorized, "authenticated principal is required to resolve a permission request")
	}
	sid := strings.TrimSpace(in.SessionID)
	if sid == "" {
		return PermissionDecisionOutcome{}, domain.NewError(domain.ErrCodeValidation, "session_id is required")
	}
	reqID := strings.TrimSpace(in.RequestID)
	if reqID == "" {
		return PermissionDecisionOutcome{}, domain.NewError(domain.ErrCodeValidation, "permission request id is required")
	}
	outcome := strings.ToLower(strings.TrimSpace(in.Outcome))
	optID := strings.TrimSpace(in.OptionID)
	optKind := strings.ToLower(strings.TrimSpace(in.OptionKind))
	switch outcome {
	case "selected":
		if optID == "" {
			return PermissionDecisionOutcome{}, domain.NewError(domain.ErrCodeValidation, "option_id is required when permission outcome is selected")
		}
	case "cancelled":
		// Cancelled outcomes do not require an option_id.
	default:
		return PermissionDecisionOutcome{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid permission outcome %q (want selected or cancelled)", in.Outcome))
	}

	decision := classifyPermissionDecision(outcome, optID, optKind)
	source := strings.TrimSpace(in.Source)
	if source == "" {
		source = "acp_ws"
	}
	toolTitle := strings.TrimSpace(in.ToolTitle)
	toolKind := strings.TrimSpace(in.ToolKind)
	now := in.Now
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	reason := buildPermissionAuditReason(source, outcome, optID, optKind, toolTitle, toolKind)
	var out PermissionDecisionOutcome
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		sess, getErr := repos.Sessions.GetSession(ctx, sid)
		if getErr != nil {
			return getErr
		}
		updated, updErr := repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{
			TouchActivity: true,
		})
		if updErr != nil {
			return updErr
		}
		auditRec := domain.ApprovalRecord{
			GateID:        fmt.Sprintf("acp-perm:%s:%s", updated.ID.String(), reqID),
			Principal:     in.Principal.CanonicalID(),
			PrincipalKey:  in.Principal.Key(),
			PrincipalName: in.Principal.DisplayName(),
			Roles:         domain.NormalizeRoles(in.Principal.Roles),
			AuthMethod:    in.Principal.AuthMethod,
			AMR:           in.Principal.NormalizedAMR(),
			Decision:      decision,
			Reason:        reason,
			CreatedAt:     now,
		}
		if vErr := auditRec.Validate(); vErr != nil {
			return vErr
		}
		auditID, insErr := repos.Approvals.InsertApprovalAudit(ctx, auditRec)
		if insErr != nil {
			return insErr
		}
		auditRec.ID = auditID

		evPayload := map[string]any{
			"type":            "permission_resolved",
			"sessionId":       updated.ACPSessionID,
			"id":              reqID,
			"outcome":         outcome,
			"option":          optID,
			"optionKind":      optKind,
			"decision":        string(decision),
			"resolvedBy":      in.Principal.CanonicalID(),
			"source":          source,
			"approvalAuditId": auditID,
		}
		if toolTitle != "" {
			evPayload["toolTitle"] = toolTitle
		}
		if toolKind != "" {
			evPayload["toolKind"] = toolKind
		}
		ev, evErr := repos.Sessions.AppendSessionEvent(ctx, updated.ID.String(), "permission_resolved", evPayload)
		if evErr != nil {
			return evErr
		}
		out = PermissionDecisionOutcome{
			Session:  updated,
			Approval: auditRec,
			Event:    ev,
		}
		return nil
	}); err != nil {
		return PermissionDecisionOutcome{}, err
	}
	return out, nil
}

func classifyPermissionDecision(outcome, optID, optKind string) domain.ApprovalDecision {
	if outcome == "cancelled" {
		return domain.DecisionCancel
	}
	if strings.HasPrefix(optKind, "reject") || strings.HasPrefix(optKind, "deny") {
		return domain.DecisionReject
	}
	lowerOpt := strings.ToLower(optID)
	if strings.HasPrefix(lowerOpt, "reject") || strings.HasPrefix(lowerOpt, "deny") {
		return domain.DecisionReject
	}
	return domain.DecisionApprove
}

func buildPermissionAuditReason(source, outcome, optID, optKind, toolTitle, toolKind string) string {
	var parts []string
	parts = append(parts, source+": "+outcome)
	if optID != "" {
		parts = append(parts, "option="+optID)
	}
	if optKind != "" {
		parts = append(parts, "kind="+optKind)
	}
	if toolTitle != "" {
		parts = append(parts, "tool="+toolTitle)
	} else if toolKind != "" {
		parts = append(parts, "tool_kind="+toolKind)
	}
	return strings.Join(parts, " ")
}

// GetSessionUsage returns cumulative token and USD metering recorded for
// sessionID within tenantID.
func (s *InteractiveSessionService) GetSessionUsage(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID string,
) (store.UsageAggregate, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return store.UsageAggregate{}, err
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return store.UsageAggregate{}, domain.NewError(domain.ErrCodeValidation, "session_id is required")
	}
	var agg store.UsageAggregate
	if err := s.store.Read(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		agg, err = repos.Metering.AggregateUsage(ctx, store.UsageFilter{SessionID: sid})
		return err
	}); err != nil {
		return store.UsageAggregate{}, err
	}
	return agg, nil
}

// AggregateUsageBySessions returns cumulative token and USD metering per
// session ID within a single tenant-scoped read transaction.
func (s *InteractiveSessionService) AggregateUsageBySessions(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionIDs []string,
) (map[string]store.UsageAggregate, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return nil, err
	}
	out := make(map[string]store.UsageAggregate, len(sessionIDs))
	if len(sessionIDs) == 0 {
		return out, nil
	}
	if err := s.store.Read(ctx, cleanTID, func(repos store.Repos) error {
		seen := make(map[string]struct{}, len(sessionIDs))
		for _, rawID := range sessionIDs {
			sid := strings.TrimSpace(rawID)
			if sid == "" {
				continue
			}
			if _, dup := seen[sid]; dup {
				continue
			}
			seen[sid] = struct{}{}
			agg, aerr := repos.Metering.AggregateUsage(ctx, store.UsageFilter{SessionID: sid})
			if aerr != nil {
				return aerr
			}
			if agg.RecordCount > 0 {
				out[sid] = agg
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// AppendSessionEvent appends one ordered append-only event for sessionID.
func (s *InteractiveSessionService) AppendSessionEvent(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID, eventType string,
	payload map[string]any,
) (domain.SessionEvent, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.SessionEvent{}, err
	}
	var ev domain.SessionEvent
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		ev, err = repos.Sessions.AppendSessionEvent(ctx, strings.TrimSpace(sessionID), eventType, payload)
		return err
	}); err != nil {
		return domain.SessionEvent{}, err
	}
	return ev, nil
}

// ListSessionEvents returns historical events for sessionID with seq > afterSeq.
func (s *InteractiveSessionService) ListSessionEvents(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID string,
	afterSeq int64,
	limit int,
) ([]domain.SessionEvent, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return nil, err
	}
	var events []domain.SessionEvent
	if err := s.store.Read(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		events, err = repos.Sessions.ListSessionEvents(ctx, strings.TrimSpace(sessionID), afterSeq, limit)
		return err
	}); err != nil {
		return nil, err
	}
	return events, nil
}

// SessionEscalationInput carries normalized runtime escalation attributes.
type SessionEscalationInput struct {
	WorkstreamID string
	Kind         string
	Source       string
	Severity     domain.AttentionSeverity
	Title        string
	Message      string
	URL          string
	DecisionMode domain.DecisionMode
}

// SessionEscalationOutcome reports the persisted escalation event and optional
// runtime AttentionItem outcome.
type SessionEscalationOutcome struct {
	Session         domain.Session
	Event           domain.SessionEvent
	AttentionItemID string
	Deduplicated    bool
}

// RecordEscalation appends an "escalation" session event and persists a
// corresponding runtime AttentionItem (in the same transaction when
// Escalations and Store refer to the same store, or in a follow-up transaction
// otherwise). Attention-item persistence errors are logged non-fatally so the
// escalation event is still returned and broadcast.
func (s *InteractiveSessionService) RecordEscalation(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID string,
	in SessionEscalationInput,
) (SessionEscalationOutcome, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return SessionEscalationOutcome{}, err
	}
	sid := strings.TrimSpace(sessionID)
	urlStr := strings.TrimSpace(in.URL)
	sameEsc := s.escalations != nil && any(s.escalations) == any(s.store)

	buildAttentionItem := func(sess domain.Session, seq int64) domain.AttentionItem {
		wsID := strings.TrimSpace(in.WorkstreamID)
		if wsID == "" {
			wsID = sess.ID.String()
		}
		return domain.AttentionItem{
			ID:           fmt.Sprintf("esc-%s-%d", sess.ID, seq),
			Kind:         domain.AttentionKindEscalation,
			Category:     domain.AttentionCategoryRuntime,
			Source:       in.Source,
			Severity:     in.Severity,
			Title:        in.Title,
			Summary:      in.Message,
			Status:       domain.AttentionStatusPending,
			DecisionMode: in.DecisionMode,
			WorkstreamID: domain.WorkstreamID(wsID),
			URL:          urlStr,
			Metadata: map[string]any{
				"session_id": sess.ID.String(),
				"kind":       in.Kind,
				"url":        urlStr,
				"principal":  sess.OwnerPrincipal,
			},
		}
	}

	var out SessionEscalationOutcome
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var txErr error
		out.Session, txErr = repos.Sessions.GetSession(ctx, sid)
		if txErr != nil {
			return txErr
		}
		out.Event, txErr = repos.Sessions.AppendSessionEvent(ctx, out.Session.ID.String(), "escalation", map[string]any{
			"type":          "escalation",
			"sessionId":     out.Session.ACPSessionID,
			"kind":          in.Kind,
			"source":        in.Source,
			"severity":      string(in.Severity),
			"title":         in.Title,
			"message":       in.Message,
			"url":           urlStr,
			"decision_mode": string(in.DecisionMode),
		})
		if txErr != nil {
			return txErr
		}
		if sameEsc {
			item, created, aerr := repos.Execution.CreateAttentionItem(ctx, buildAttentionItem(out.Session, out.Event.Seq))
			if aerr != nil {
				s.log.Warn("interactive session escalation failed to persist attention item",
					slog.String("session_id", out.Session.ID.String()),
					slog.String("error", aerr.Error()),
				)
			} else {
				out.AttentionItemID = item.ID
				out.Deduplicated = !created
			}
		}
		return nil
	}); err != nil {
		return SessionEscalationOutcome{}, err
	}

	if s.escalations != nil && !sameEsc {
		var (
			item    domain.AttentionItem
			created bool
		)
		aerr := s.escalations.WithTx(ctx, cleanTID, func(repos store.Repos) error {
			var txErr error
			item, created, txErr = repos.Execution.CreateAttentionItem(ctx, buildAttentionItem(out.Session, out.Event.Seq))
			return txErr
		})
		if aerr != nil {
			s.log.Warn("interactive session escalation failed to persist attention item",
				slog.String("session_id", out.Session.ID.String()),
				slog.String("error", aerr.Error()),
			)
		} else {
			out.AttentionItemID = item.ID
			out.Deduplicated = !created
		}
	}
	return out, nil
}

// ListIdleSessions lists running sessions in tenantID whose idle timeout has
// elapsed as of now.
func (s *InteractiveSessionService) ListIdleSessions(
	ctx context.Context,
	tenantID domain.TenantID,
	now time.Time,
) ([]domain.Session, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return nil, err
	}
	var idleRows []domain.Session
	if err := s.store.Read(ctx, cleanTID, func(repos store.Repos) error {
		var err error
		idleRows, err = repos.Sessions.ListIdleSessions(ctx, now)
		return err
	}); err != nil {
		return nil, err
	}
	return idleRows, nil
}

// RecordIdleHibernated atomically transitions an idle session to hibernated,
// clears ephemeral sandbox/broker handles, and appends a "hibernated" event.
func (s *InteractiveSessionService) RecordIdleHibernated(
	ctx context.Context,
	tenantID domain.TenantID,
	sessionID, checkpointRef string,
) (domain.Session, domain.SessionEvent, error) {
	cleanTID, err := s.checkTenantStore(tenantID)
	if err != nil {
		return domain.Session{}, domain.SessionEvent{}, err
	}
	sid := strings.TrimSpace(sessionID)
	hibStatus := domain.SessionStatusHibernated
	ckpt := checkpointRef
	empty := ""
	var (
		updated domain.Session
		hibEv   domain.SessionEvent
	)
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sid, store.InteractiveSessionUpdate{
			Status:        &hibStatus,
			CheckpointRef: &ckpt,
			SandboxID:     &empty,
			BrokerURL:     &empty,
			Metadata:      map[string]any{"hibernation_reason": "idle_timeout"},
		})
		if txErr != nil {
			return txErr
		}
		var evErr error
		hibEv, evErr = repos.Sessions.AppendSessionEvent(ctx, sid, "hibernated", map[string]any{
			"type":          "hibernated",
			"sessionId":     updated.ACPSessionID,
			"checkpointRef": ckpt,
			"reason":        "idle_timeout",
		})
		if evErr != nil {
			s.log.Warn("interactive session failed to append hibernated event",
				slog.String("session_id", sid),
				slog.String("error", evErr.Error()),
			)
		}
		return nil
	}); err != nil {
		return domain.Session{}, domain.SessionEvent{}, err
	}
	return updated, hibEv, nil
}
