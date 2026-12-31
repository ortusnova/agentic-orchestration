package apihttp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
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

	seedCheckpointRef := strings.TrimSpace(req.SeedCheckpointRef)
	if seedCheckpointRef != "" {
		if !isSafeSnapshotRef(seedCheckpointRef) {
			return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_seed_checkpoint_ref", "seed_checkpoint_ref contains invalid characters")
		}
		resolvedRef, authErr := m.authorizeSnapshotRef(ctx, tenantID, principal, seedCheckpointRef)
		if authErr != nil {
			return CreateSessionResponse{}, authErr
		}
		seedCheckpointRef = resolvedRef
		if m.snapshots != nil {
			if _, headErr := m.snapshots.HeadSnapshot(ctx, tenantID, seedCheckpointRef); headErr != nil {
				if errors.Is(headErr, ErrSnapshotNotFound) {
					return CreateSessionResponse{}, newSessionError(http.StatusNotFound, "seed_snapshot_not_found", "seed_checkpoint_ref was not found in this tenant's snapshot store")
				}
				return CreateSessionResponse{}, mapPolicyOrStoreErr(headErr)
			}
		}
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
	localCoWHost, lerr := normalizeLocalCoWHostID(req.LocalCoWHost)
	if lerr != nil {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_local_cow_host", lerr.Error())
	}
	hasLocalBinding := false
	for _, b := range validated.Bindings {
		if strings.EqualFold(b.Scheme, filespolicy.LocalScheme) || strings.HasPrefix(strings.ToLower(strings.TrimSpace(b.URI)), filespolicy.LocalScheme+"://") {
			hasLocalBinding = true
			break
		}
	}
	if hasLocalBinding && localCoWHost == "" {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "missing_local_cow_host", "local:// workspace bindings require local_cow_host affinity so the session schedules strictly on the matching host worker")
	}

	placement := BuildLeasePlacement(m.deployEnv, m.catalog, validated, req.Packs, req.WarmBaselines, "")
	if localCoWHost != "" {
		placement.LocalCoWHost = localCoWHost
		placement.Nested = true
		placement.Backend = LeaseBackendSmolvm
	}

	forgeRepos, ferr := normalizeForgeRepoSpecs(req.ForgeRepos)
	if ferr != nil {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_forge_repos", ferr.Error())
	}

	leaseSpec := LeaseSpec{
		SessionID:           sid,
		Principal:           principal.CanonicalID(),
		Profile:             validated.Profile,
		WorkClass:           validated.WorkClass,
		DeployEnv:           placement.DeployEnv,
		Nested:              placement.Nested,
		WorkspaceURI:        primaryURI,
		Bindings:            validated.Bindings,
		ForgeRepos:          forgeRepos,
		Model:               effModel,
		CapabilityGrantID:   capGrant.GrantID,
		IdleTimeoutSeconds:  effIdle,
		ResumeCheckpointRef: seedCheckpointRef,
		SessionMode:         string(effMode),
		Placement:           placement,
	}

	grantSummary := buildCapabilityGrantSummary(capGrant, validated)
	bindingsMaps := validatedBindingsToMaps(validated.Bindings)

	meta := make(map[string]any, len(req.Metadata)+5)
	maps.Copy(meta, req.Metadata)
	meta["session_mode"] = string(effMode)
	if wsID != "" {
		meta["workstream_id"] = wsID
	}
	if len(forgeRepos) > 0 {
		meta["forge_repos"] = forgeRepos
	}
	if len(placement.Packs) > 0 {
		meta["packs"] = placement.Packs
	}
	if len(placement.WarmBaselines) > 0 {
		meta["warm_baselines"] = placement.WarmBaselines
	}
	if placement.LocalCoWHost != "" {
		meta["local_cow_host"] = placement.LocalCoWHost
	}

	// Persist the session row BEFORE triggering Hatchet interactive:sandbox-lease
	// so fast worker callbacks (POST /api/v1/sessions/{id}/broker) never race
	// ahead of the initial INSERT and hit 404 session_not_found.
	created, err := m.svc.CreateSession(ctx, tenantID, domain.Session{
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
		CheckpointRef:      seedCheckpointRef,
		CapabilityGrant:    grantSummary,
		IdleTimeoutSeconds: effIdle,
		Metadata:           meta,
	})
	if err != nil {
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}

	handle, err := m.hatchet.StartLease(ctx, leaseSpec)
	if err != nil {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, delErr := m.svc.DeleteSession(delCtx, tenantID, sid); delErr != nil {
			m.log.Warn("interactive session cleanup failed after StartLease error",
				slog.String("session_id", sid),
				slog.String("error", delErr.Error()),
			)
		}
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}

	// Atomically merge lease handle fields without clobbering BrokerURL/SandboxID/WorkerID
	// already registered by an in-flight worker callback, and emit the initial state event.
	created, stateEv, err := m.svc.FinalizeSessionStart(ctx, tenantID, sid, service.SessionStartFinalizeInput{
		BaseMetadata: meta,
		WarmPool:     handle.WarmPool,
		Backend:      handle.Backend,
		WorkerID:     handle.WorkerID,
		HatchetRunID: handle.HatchetRunID,
		SandboxID:    handle.SandboxID,
		BrokerURL:    handle.BrokerURL,
		ACPSessionID: handle.ACPSessionID,
		SessionMode:  SessionModeInteractive,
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
		if _, delErr := m.svc.DeleteSession(stopCtx, tenantID, sid); delErr != nil {
			m.log.Warn("interactive session row cleanup failed after finalize error",
				slog.String("session_id", sid),
				slog.String("error", delErr.Error()),
			)
		}
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if stateEv.Seq > 0 {
		m.broadcastEvent(tenantID, sid, stateEv)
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
		ConfigOptions:   m.ConfigOptionsForPrincipal(ctx, principal, created),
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
	rows, err := m.svc.ListSessions(ctx, tenantID, filter)
	if err != nil {
		return nil, mapPolicyOrStoreErr(err)
	}
	sessionIDs := make([]string, 0, len(rows))
	for _, r := range rows {
		sessionIDs = append(sessionIDs, r.ID.String())
	}
	usageBySession, uerr := m.svc.AggregateUsageBySessions(ctx, tenantID, sessionIDs)
	if uerr != nil {
		m.log.Debug("interactive session list usage aggregation failed", slog.String("error", uerr.Error()))
	}
	out := make([]SessionDTO, 0, len(rows))
	for _, r := range rows {
		dto := sessionToDTO(r, nil)
		if agg, ok := usageBySession[r.ID.String()]; ok && agg.RecordCount > 0 {
			dto.Usage = usageAggregateToDTO(agg)
		}
		out = append(out, dto)
	}
	return out, nil
}

// Get returns a session and its active grants after enforcing owner/approver ACLs.
func (m *InteractiveSessionManager) Get(ctx context.Context, principal domain.Principal, sessionID string) (SessionDTO, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return SessionDTO{}, err
	}
	grants, err := m.svc.ListActiveGrants(ctx, tenantID, sess.ID.String(), m.clock().UTC())
	if err != nil {
		return SessionDTO{}, mapPolicyOrStoreErr(err)
	}
	dto := sessionToDTO(sess, grants)
	if agg, uerr := m.svc.GetSessionUsage(ctx, tenantID, sess.ID.String()); uerr == nil && agg.RecordCount > 0 {
		dto.Usage = usageAggregateToDTO(agg)
	}
	return dto, nil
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
	if _, err := m.svc.DeleteSession(ctx, tenantID, sess.ID.String()); err != nil {
		return DeleteSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	m.cancelActiveTurn(tenantID, sess.ID.String())
	m.deleteBrokerToken(tenantID, sess.ID.String())
	m.clearPendingPermissions(tenantID, sess.ID.String())
	m.dropSubscribers(tenantID, sess.ID.String())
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
	if nextStatus == domain.SessionStatusHibernated {
		m.deleteBrokerToken(tenantID, sess.ID.String())
		m.clearPendingPermissions(tenantID, sess.ID.String())
	}
	updated, ckptEv, err := m.svc.RecordCheckpoint(ctx, tenantID, sess.ID.String(), service.SessionCheckpointInput{
		NextStatus:    nextStatus,
		CheckpointRef: res.CheckpointRef,
		Hibernate:     hibernate,
	})
	if err != nil {
		return CheckpointSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if ckptEv.Seq > 0 {
		m.broadcastEvent(tenantID, sess.ID.String(), ckptEv)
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

// CloseSession releases active runtime resources for sessionID (hibernating
// running sessions so they remain reloadable via session/load) and succeeds
// idempotently when the session is already hibernated or stopped.
func (m *InteractiveSessionManager) CloseSession(ctx context.Context, principal domain.Principal, sessionID string) (SessionDTO, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return SessionDTO{}, err
	}
	m.cancelActiveTurn(tenantID, sess.ID.String())
	m.clearPendingPermissions(tenantID, sess.ID.String())
	if sess.Status == domain.SessionStatusHibernated || sess.Status == domain.SessionStatusStopped || sess.Status == domain.SessionStatusFailed {
		return sessionToDTO(sess, nil), nil
	}
	res, err := m.Hibernate(ctx, principal, sess.ID.String())
	if err != nil {
		return SessionDTO{}, err
	}
	return res.Session, nil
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
	if err := m.svc.MarkSessionResuming(ctx, tenantID, sess.ID.String()); err != nil {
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
	resumeForgeRepos, _ := normalizeForgeRepoSpecs(parseRPCForgeRepos(sess.Metadata["forge_repos"], nil))
	resumeSpec := LeaseSpec{
		SessionID:           sess.ID.String(),
		Principal:           sess.OwnerPrincipal,
		Profile:             sess.Profile,
		WorkClass:           sess.WorkClass,
		DeployEnv:           m.deployEnv,
		Nested:              sess.Nested,
		WorkspaceURI:        sess.WorkspaceURI,
		Bindings:            mapsToValidatedBindings(sess.WorkspaceBindings),
		ForgeRepos:          resumeForgeRepos,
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
			if revErr := m.svc.RevertSessionHibernated(ctx, tenantID, sess.ID.String()); revErr != nil {
				m.log.Warn("interactive session failed to revert to hibernated after ResumeLease error",
					slog.String("session_id", sess.ID.String()),
					slog.String("error", revErr.Error()),
				)
			}
		}
		return domain.Session{}, false, mapPolicyOrStoreErr(err)
	}

	updated, resumeEv, err := m.svc.RecordSessionResumed(ctx, tenantID, sess.ID.String(), service.SessionResumeInput{
		Backend:       handle.Backend,
		WorkerID:      handle.WorkerID,
		HatchetRunID:  handle.HatchetRunID,
		SandboxID:     handle.SandboxID,
		BrokerURL:     handle.BrokerURL,
		CheckpointRef: sess.CheckpointRef,
	})
	if err != nil {
		return domain.Session{}, false, mapPolicyOrStoreErr(err)
	}
	if resumeEv.Seq > 0 {
		m.broadcastEvent(tenantID, sess.ID.String(), resumeEv)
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
	m.cancelActiveTurn(tenantID, sess.ID.String())
	m.deleteBrokerToken(tenantID, sess.ID.String())
	m.clearPendingPermissions(tenantID, sess.ID.String())
	updated, endedEv, err := m.svc.RecordSessionStopped(ctx, tenantID, sess.ID.String(), ckptRef, cleanReason)
	if err != nil {
		return StopSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if endedEv.Seq > 0 {
		m.broadcastEvent(tenantID, sess.ID.String(), endedEv)
	}
	m.log.Info("interactive session stopped", slog.String("session_id", sess.ID.String()), slog.String("reason", cleanReason))
	return StopSessionResponse{
		Session:       sessionToDTO(updated, nil),
		CheckpointRef: ckptRef,
	}, nil
}
