package apihttp

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
)

// Create validates workspace bindings and group-scoped session profile rules,
// mints an HMAC-signed capability grant, starts a capability-placed Hatchet v1
// interactive:sandbox-lease, and persists the session.
func (m *InteractiveSessionManager) Create(ctx context.Context, principal domain.Principal, req CreateSessionRequest) (CreateSessionResponse, error) {
	if !principal.IsAuthenticated() {
		return CreateSessionResponse{}, newSessionError(http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
	}
	tenantID, err := tenantIDFromPrincipal(principal)
	if err != nil {
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if m.filesPolicy == nil {
		return CreateSessionResponse{}, newSessionError(http.StatusForbidden, "files_policy_unconfigured", "session files policy is not configured")
	}

	sid := strings.TrimSpace(req.SessionID)
	if sid == "" {
		sid = "isess-" + randomHexToken(6)
	} else if !isSafePathSegment(sid) {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_session_id", "session_id contains invalid characters")
	}

	profileName := strings.TrimSpace(req.Profile)
	if profileName == "" {
		profileName = "standard"
	}

	caller := callerFromPrincipal(principal)
	startTime := m.clock().UTC()

	validated, err := m.filesPolicy.ValidateBindings(filespolicy.ValidateBindingsRequest{
		Caller:          caller,
		Profile:         profileName,
		WorkspaceURI:    strings.TrimSpace(req.WorkspaceURI),
		Bindings:        req.Bindings,
		Nested:          req.Nested,
		RequestedScopes: req.RequestedScopes,
		Model:           strings.TrimSpace(req.Model),
		FilesOnly:       false,
	})
	if err != nil {
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if len(validated.Bindings) == 0 {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "missing_workspace", "workspace_uri or at least one binding is required")
	}

	capGrant, err := m.filesPolicy.MintCapabilityGrant(filespolicy.MintGrantRequest{
		Caller:          caller,
		Profile:         profileName,
		SessionID:       sid,
		WorkspaceURI:    strings.TrimSpace(req.WorkspaceURI),
		Bindings:        req.Bindings,
		Nested:          req.Nested,
		RequestedScopes: req.RequestedScopes,
		Model:           strings.TrimSpace(req.Model),
		FilesOnly:       false,
	})
	if err != nil {
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}

	effIdle := defaultSessionIdleTimeoutSecs
	if profCfg, ok := m.filesPolicy.Policy().SessionProfiles[profileName]; ok && profCfg.IdleTimeoutSeconds > 0 {
		effIdle = profCfg.IdleTimeoutSeconds
	}
	if req.IdleTimeoutSeconds != nil {
		effIdle = *req.IdleTimeoutSeconds
	}
	if effIdle <= 0 {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_idle_timeout", "idle_timeout_seconds must be positive")
	}

	effMode := domain.SessionMode(strings.ToLower(strings.TrimSpace(string(req.Mode))))
	if effMode == "" {
		effMode = domain.SessionModeInteractive
	}
	if !domain.IsValidSessionMode(effMode) {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_session_mode", fmt.Sprintf("invalid session mode %q (want interactive, autonomous, or hybrid)", req.Mode))
	}
	wsID := strings.TrimSpace(req.WorkstreamID)
	if wsID != "" && !isSafePathSegment(wsID) {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_workstream_id", "workstream_id contains invalid characters")
	}

	effModel := strings.TrimSpace(req.Model)
	if effModel == "" {
		effModel = m.defaultModel
	}
	effProvider := strings.TrimSpace(req.Provider)
	if effProvider == "" {
		if prov, _, ok := strings.Cut(effModel, "/"); ok {
			effProvider = prov
		}
	}

	primaryURI := validated.Bindings[0].URI
	placement := BuildLeasePlacement(m.deployEnv, m.catalog, validated, req.Packs, req.WarmBaselines, "")

	leaseSpec := LeaseSpec{
		SessionID:          sid,
		Principal:          principal.CanonicalID(),
		Profile:            validated.Profile,
		WorkClass:          validated.WorkClass,
		DeployEnv:          placement.DeployEnv,
		Nested:             placement.Nested,
		WorkspaceURI:       primaryURI,
		Bindings:           validated.Bindings,
		Model:              effModel,
		CapabilityGrantID:  capGrant.GrantID,
		IdleTimeoutSeconds: effIdle,
		SessionMode:        string(effMode),
		Placement:          placement,
	}

	grantSummary := buildCapabilityGrantSummary(capGrant, validated)
	bindingsMaps := validatedBindingsToMaps(validated.Bindings)

	meta := make(map[string]any, len(req.Metadata)+4)
	maps.Copy(meta, req.Metadata)
	meta["session_mode"] = string(effMode)
	if wsID != "" {
		meta["workstream_id"] = wsID
	}
	if len(placement.Packs) > 0 {
		meta["packs"] = placement.Packs
	}
	if len(placement.WarmBaselines) > 0 {
		meta["warm_baselines"] = placement.WarmBaselines
	}

	// Persist the session row BEFORE triggering Hatchet interactive:sandbox-lease
	// so fast worker callbacks (POST /api/v1/sessions/{id}/broker) never race
	// ahead of the initial INSERT and hit 404 session_not_found.
	var created domain.Session
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		created, txErr = repos.Sessions.CreateSession(ctx, domain.Session{
			ID:                 domain.SessionID(sid),
			Mode:               effMode,
			WorkstreamID:       domain.WorkstreamID(wsID),
			OwnerPrincipal:     principal.CanonicalID(),
			OwnerKey:           principal.Key(),
			OwnerGroups:        slices.Clone(principal.Groups),
			Profile:            validated.Profile,
			WorkClass:          validated.WorkClass,
			Status:             domain.SessionStatusCreating,
			WorkspaceURI:       primaryURI,
			WorkspaceBindings:  bindingsMaps,
			Model:              effModel,
			Provider:           effProvider,
			Nested:             placement.Nested,
			Backend:            placement.Backend,
			ACPSessionID:       sid,
			CapabilityGrant:    grantSummary,
			IdleTimeoutSeconds: effIdle,
			Metadata:           meta,
		})
		return txErr
	})
	if err != nil {
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}

	handle, err := m.hatchet.StartLease(ctx, leaseSpec)
	if err != nil {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if delErr := m.store.WithTx(delCtx, tenantID, func(repos store.Repos) error {
			_, derr := repos.Sessions.DeleteSession(delCtx, sid)
			return derr
		}); delErr != nil {
			m.log.Warn("interactive session cleanup failed after StartLease error",
				slog.String("session_id", sid),
				slog.String("error", delErr.Error()),
			)
		}
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}

	// Atomically merge lease handle fields without clobbering BrokerURL/SandboxID/WorkerID
	// already registered by an in-flight worker callback, and emit the initial state event.
	var stateEv domain.SessionEvent
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		cur, curErr := repos.Sessions.GetSession(ctx, sid)
		mergedMeta := make(map[string]any, len(meta)+1)
		maps.Copy(mergedMeta, meta)
		if curErr == nil && len(cur.Metadata) > 0 {
			maps.Copy(mergedMeta, cur.Metadata)
		}
		mergedMeta["warm_pool"] = handle.WarmPool

		runningStatus := domain.SessionStatusRunning
		patch := store.InteractiveSessionUpdate{
			Status:   &runningStatus,
			Metadata: mergedMeta,
		}
		if handle.Backend != "" && (curErr != nil || cur.Backend == "") {
			b := handle.Backend
			patch.Backend = &b
		}
		if handle.WorkerID != "" && (curErr != nil || cur.WorkerID == "") {
			w := handle.WorkerID
			patch.WorkerID = &w
		}
		if handle.HatchetRunID != "" {
			r := handle.HatchetRunID
			patch.HatchetRunID = &r
		}
		if handle.SandboxID != "" && (curErr != nil || cur.SandboxID == "") {
			sb := handle.SandboxID
			patch.SandboxID = &sb
		}
		if handle.BrokerURL != "" && (curErr != nil || cur.BrokerURL == "") {
			bu := handle.BrokerURL
			patch.BrokerURL = &bu
		}
		if acpID := strings.TrimSpace(handle.ACPSessionID); acpID != "" {
			patch.ACPSessionID = &acpID
		}
		var updErr error
		created, updErr = repos.Sessions.UpdateSession(ctx, sid, patch)
		if updErr != nil {
			return updErr
		}
		stateEv, _ = repos.Sessions.AppendSessionEvent(ctx, sid, "state", map[string]any{
			"type":        "state",
			"floor":       "human",
			"sessionId":   created.ACPSessionID,
			"sessionMode": SessionModeInteractive,
			"status":      string(created.Status),
			"backend":     created.Backend,
			"workerId":    created.WorkerID,
		})
		return nil
	})
	if err != nil {
		// Best-effort cleanup of the started Hatchet lease and row so no orphan sandbox leaks.
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, stopErr := m.hatchet.StopLease(stopCtx, sid, handle.HatchetRunID, "create_failed"); stopErr != nil {
			m.log.Warn("interactive session cleanup failed after store error",
				slog.String("session_id", sid),
				slog.String("hatchet_run_id", handle.HatchetRunID),
				slog.String("error", stopErr.Error()),
			)
		}
		_ = m.store.WithTx(stopCtx, tenantID, func(repos store.Repos) error {
			_, derr := repos.Sessions.DeleteSession(stopCtx, sid)
			return derr
		})
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if stateEv.Seq > 0 {
		m.broadcastEvent(sid, stateEv)
	}
	m.emitSpan(ctx, OTLPSpan{
		Name:      "interactive.session.create",
		SessionID: sid,
		Principal: created.OwnerPrincipal,
		Profile:   created.Profile,
		Backend:   created.Backend,
		Model:     created.Model,
		StartTime: startTime,
		EndTime:   m.clock().UTC(),
		ExtraAttrs: map[string]any{
			"ao.nested":        created.Nested,
			"ao.workspace_uri": created.WorkspaceURI,
		},
	})
	m.log.Info("interactive session created",
		slog.String("session_id", sid),
		slog.String("principal", created.OwnerPrincipal),
		slog.String("profile", created.Profile),
		slog.String("backend", created.Backend),
		slog.Bool("nested", created.Nested),
	)

	dto := sessionToDTO(created, nil)
	return CreateSessionResponse{
		Session:         dto,
		CapabilityToken: capGrant.GrantToken,
		CapabilityGrant: grantSummary,
		ConfigOptions:   m.ConfigOptions(created, nil),
		WSPath:          "/api/v1/acp",
		EventsPath:      "/api/v1/sessions/" + sid + "/events",
		CommandsPath:    "/api/v1/sessions/" + sid + "/commands",
	}, nil
}

// List lists interactive sessions scoped to principal unless IncludeAll && CanApprove.
func (m *InteractiveSessionManager) List(ctx context.Context, principal domain.Principal, opts SessionListOptions) ([]SessionDTO, error) {
	if !principal.IsAuthenticated() {
		return nil, newSessionError(http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
	}
	tenantID, err := tenantIDFromPrincipal(principal)
	if err != nil {
		return nil, mapPolicyOrStoreErr(err)
	}
	filter := store.InteractiveSessionFilter{
		OwnerPrincipal: principal.CanonicalID(),
		Profile:        strings.TrimSpace(opts.Profile),
		Limit:          opts.Limit,
	}
	if opts.IncludeAll && principal.CanApprove() {
		filter.OwnerPrincipal = ""
	}
	if st := strings.TrimSpace(opts.Status); st != "" {
		ds := domain.SessionStatus(st)
		if !domain.IsValidSessionStatus(ds) {
			return nil, newSessionError(http.StatusBadRequest, "invalid_status", fmt.Sprintf("invalid session status %q", st))
		}
		filter.Status = ds
	}
	var rows []domain.Session
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		rows, listErr = repos.Sessions.ListSessions(ctx, filter)
		return listErr
	})
	if err != nil {
		return nil, mapPolicyOrStoreErr(err)
	}
	out := make([]SessionDTO, 0, len(rows))
	for _, r := range rows {
		out = append(out, sessionToDTO(r, nil))
	}
	return out, nil
}

// Get returns a session and its active grants after enforcing owner/approver ACLs.
func (m *InteractiveSessionManager) Get(ctx context.Context, principal domain.Principal, sessionID string) (SessionDTO, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return SessionDTO{}, err
	}
	var grants []domain.SessionGrant
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		grants, listErr = repos.Sessions.ListSessionGrants(ctx, sess.ID.String(), true, m.clock().UTC())
		return listErr
	})
	if err != nil {
		return SessionDTO{}, mapPolicyOrStoreErr(err)
	}
	return sessionToDTO(sess, grants), nil
}

// GetDomainSession returns the raw domain.Session after enforcing owner/approver ACLs.
func (m *InteractiveSessionManager) GetDomainSession(ctx context.Context, principal domain.Principal, sessionID string) (domain.Session, error) {
	sess, _, err := m.requireAccess(ctx, principal, sessionID)
	return sess, err
}

// Delete stops any running lease and removes the session, its grants, and events.
func (m *InteractiveSessionManager) Delete(ctx context.Context, principal domain.Principal, sessionID string) (DeleteSessionResponse, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return DeleteSessionResponse{}, err
	}
	if sess.Status == domain.SessionStatusRunning || sess.Status == domain.SessionStatusResuming {
		if _, err := m.hatchet.StopLease(ctx, sess.ID.String(), sess.HatchetRunID, "deleted by user"); err != nil {
			return DeleteSessionResponse{}, mapPolicyOrStoreErr(err)
		}
	}
	if err := m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		_, derr := repos.Sessions.DeleteSession(ctx, sess.ID.String())
		return derr
	}); err != nil {
		return DeleteSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	m.cancelActiveTurn(sess.ID.String())
	m.deleteBrokerToken(sess.ID.String())
	m.dropSubscribers(sess.ID.String())
	m.log.Info("interactive session deleted", slog.String("session_id", sess.ID.String()), slog.String("principal", principal.CanonicalID()))
	return DeleteSessionResponse{Deleted: true, ID: sess.ID.String()}, nil
}

// Checkpoint checkpoints a running/hibernated session and optionally hibernates it.
func (m *InteractiveSessionManager) Checkpoint(ctx context.Context, principal domain.Principal, sessionID string, hibernate bool) (CheckpointSessionResponse, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return CheckpointSessionResponse{}, err
	}
	if sess.Status == domain.SessionStatusStopped || sess.Status == domain.SessionStatusFailed {
		return CheckpointSessionResponse{}, newSessionError(http.StatusConflict, "session_not_active", fmt.Sprintf("cannot checkpoint session in status %q", sess.Status))
	}
	startTime := m.clock().UTC()
	res, err := m.hatchet.CheckpointLease(ctx, sess.ID.String(), sess.HatchetRunID, hibernate)
	if err != nil {
		return CheckpointSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	nextStatus := sess.Status
	if hibernate || res.Hibernated {
		nextStatus = domain.SessionStatusHibernated
	}
	patch := store.InteractiveSessionUpdate{
		Status:        &nextStatus,
		CheckpointRef: &res.CheckpointRef,
		TouchActivity: !hibernate,
	}
	if nextStatus == domain.SessionStatusHibernated {
		m.deleteBrokerToken(sess.ID.String())
		empty := ""
		patch.SandboxID = &empty
		patch.BrokerURL = &empty
	}
	var (
		updated domain.Session
		ckptEv  domain.SessionEvent
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID.String(), patch)
		if txErr != nil {
			return txErr
		}
		ckptEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "checkpoint", map[string]any{
			"type":          "checkpoint",
			"sessionId":     updated.ACPSessionID,
			"checkpointRef": res.CheckpointRef,
			"hibernated":    nextStatus == domain.SessionStatusHibernated,
			"status":        string(nextStatus),
		})
		return nil
	})
	if err != nil {
		return CheckpointSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if ckptEv.Seq > 0 {
		m.broadcastEvent(sess.ID.String(), ckptEv)
	}
	m.emitSpan(ctx, OTLPSpan{
		Name:      "interactive.session.checkpoint",
		SessionID: sess.ID.String(),
		Principal: principal.CanonicalID(),
		Profile:   updated.Profile,
		Backend:   updated.Backend,
		Model:     updated.Model,
		StartTime: startTime,
		EndTime:   m.clock().UTC(),
		ExtraAttrs: map[string]any{
			"ao.hibernated":     nextStatus == domain.SessionStatusHibernated,
			"ao.checkpoint_ref": res.CheckpointRef,
		},
	})
	return CheckpointSessionResponse{
		Session:       sessionToDTO(updated, nil),
		CheckpointRef: res.CheckpointRef,
		Hibernated:    nextStatus == domain.SessionStatusHibernated,
		BytesSynced:   res.BytesSynced,
	}, nil
}

// Hibernate checkpoints and hibernates sessionID cleanly.
func (m *InteractiveSessionManager) Hibernate(ctx context.Context, principal domain.Principal, sessionID string) (CheckpointSessionResponse, error) {
	return m.Checkpoint(ctx, principal, sessionID, true)
}

// Resume ensures sessionID is running, transparently resuming hibernated
// sessions via Hatchet v1 with capability-only placement.
func (m *InteractiveSessionManager) Resume(ctx context.Context, principal domain.Principal, sessionID string) (domain.Session, bool, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return domain.Session{}, false, err
	}
	if sess.Status == domain.SessionStatusRunning {
		return sess, false, nil
	}
	if sess.Status == domain.SessionStatusStopped {
		return domain.Session{}, false, newSessionError(http.StatusConflict, "session_stopped", fmt.Sprintf("session %q is stopped", sessionID))
	}
	if sess.Status != domain.SessionStatusHibernated && sess.Status != domain.SessionStatusCreating && sess.Status != domain.SessionStatusResuming {
		return domain.Session{}, false, newSessionError(http.StatusConflict, "session_unavailable", fmt.Sprintf("session %q is in status %q", sessionID, sess.Status))
	}

	startTime := m.clock().UTC()
	resumingStatus := domain.SessionStatusResuming
	if err := m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		_, updErr := repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{Status: &resumingStatus})
		return updErr
	}); err != nil {
		return domain.Session{}, false, mapPolicyOrStoreErr(err)
	}

	placement := LeasePlacement{
		DeployEnv:         m.deployEnv,
		Nested:            sess.Nested,
		Backend:           sess.Backend,
		WorkClass:         sess.WorkClass,
		Packs:             extractStringSlice(sess.Metadata, "packs"),
		WarmBaselines:     extractStringSlice(sess.Metadata, "warm_baselines"),
		PreferredWorkerID: sess.WorkerID,
	}
	resumeSpec := LeaseSpec{
		SessionID:           sess.ID.String(),
		Principal:           sess.OwnerPrincipal,
		Profile:             sess.Profile,
		WorkClass:           sess.WorkClass,
		DeployEnv:           m.deployEnv,
		Nested:              sess.Nested,
		WorkspaceURI:        sess.WorkspaceURI,
		Bindings:            mapsToValidatedBindings(sess.WorkspaceBindings),
		Model:               sess.Model,
		IdleTimeoutSeconds:  sess.IdleTimeoutSeconds,
		ResumeCheckpointRef: sess.CheckpointRef,
		PreferredWorkerID:   sess.WorkerID,
		SessionMode:         SessionModeInteractive,
		Placement:           placement,
	}
	handle, err := m.hatchet.ResumeLease(ctx, resumeSpec, sess.CheckpointRef)
	if err != nil {
		// Revert to hibernated on lease failure if previously hibernated.
		if sess.Status == domain.SessionStatusHibernated {
			hib := domain.SessionStatusHibernated
			_ = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
				_, updErr := repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{Status: &hib})
				return updErr
			})
		}
		return domain.Session{}, false, mapPolicyOrStoreErr(err)
	}

	runningStatus := domain.SessionStatusRunning
	var (
		updated  domain.Session
		resumeEv domain.SessionEvent
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{
			Status:        &runningStatus,
			Backend:       &handle.Backend,
			WorkerID:      &handle.WorkerID,
			HatchetRunID:  &handle.HatchetRunID,
			SandboxID:     &handle.SandboxID,
			BrokerURL:     &handle.BrokerURL,
			TouchActivity: true,
			Metadata:      map[string]any{"resumed_from": sess.CheckpointRef},
		})
		if txErr != nil {
			return txErr
		}
		resumeEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "resumed", map[string]any{
			"type":          "resumed",
			"sessionId":     updated.ACPSessionID,
			"checkpointRef": sess.CheckpointRef,
			"backend":       updated.Backend,
			"workerId":      updated.WorkerID,
			"status":        string(updated.Status),
		})
		return nil
	})
	if err != nil {
		return domain.Session{}, false, mapPolicyOrStoreErr(err)
	}
	if resumeEv.Seq > 0 {
		m.broadcastEvent(sess.ID.String(), resumeEv)
	}
	m.emitSpan(ctx, OTLPSpan{
		Name:      "interactive.session.resume",
		SessionID: sess.ID.String(),
		Principal: principal.CanonicalID(),
		Profile:   updated.Profile,
		Backend:   updated.Backend,
		Model:     updated.Model,
		StartTime: startTime,
		EndTime:   m.clock().UTC(),
		ExtraAttrs: map[string]any{
			"ao.resumed_from": sess.CheckpointRef,
		},
	})
	return updated, true, nil
}

// Stop stops a running session via Hatchet v1 and marks it stopped.
func (m *InteractiveSessionManager) Stop(ctx context.Context, principal domain.Principal, sessionID, reason string) (StopSessionResponse, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return StopSessionResponse{}, err
	}
	cleanReason := strings.TrimSpace(reason)
	if cleanReason == "" {
		cleanReason = "stopped by user"
	}
	ckptRef := sess.CheckpointRef
	if sess.Status == domain.SessionStatusRunning || sess.Status == domain.SessionStatusResuming {
		res, err := m.hatchet.StopLease(ctx, sess.ID.String(), sess.HatchetRunID, cleanReason)
		if err != nil {
			return StopSessionResponse{}, mapPolicyOrStoreErr(err)
		}
		if res.CheckpointRef != "" {
			ckptRef = res.CheckpointRef
		}
	}
	m.cancelActiveTurn(sess.ID.String())
	m.deleteBrokerToken(sess.ID.String())
	stoppedStatus := domain.SessionStatusStopped
	empty := ""
	var (
		updated domain.Session
		endedEv domain.SessionEvent
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{
			Status:        &stoppedStatus,
			CheckpointRef: &ckptRef,
			SandboxID:     &empty,
			BrokerURL:     &empty,
			Metadata:      map[string]any{"stop_reason": cleanReason},
		})
		if txErr != nil {
			return txErr
		}
		endedEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "ended", map[string]any{
			"type":          "ended",
			"sessionId":     updated.ACPSessionID,
			"status":        string(updated.Status),
			"checkpointRef": ckptRef,
			"reason":        cleanReason,
		})
		return nil
	})
	if err != nil {
		return StopSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if endedEv.Seq > 0 {
		m.broadcastEvent(sess.ID.String(), endedEv)
	}
	m.log.Info("interactive session stopped", slog.String("session_id", sess.ID.String()), slog.String("reason", cleanReason))
	return StopSessionResponse{
		Session:       sessionToDTO(updated, nil),
		CheckpointRef: ckptRef,
	}, nil
}
