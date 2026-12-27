package apihttp

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

// ReapIdleSessions checkpoints and hibernates all running sessions past their
// idle_timeout_seconds across all active tenants (via Store.System when
// supported, or the context/configured tenant binding). Failures on individual
// sessions are logged cleanly with the actual error and session_id and recorded
// without aborting the sweep.
func (m *InteractiveSessionManager) ReapIdleSessions(ctx context.Context) ReaperSweepResult {
	now := m.clock().UTC()
	res := ReaperSweepResult{
		SweptAt: now,
		Errors:  make(map[string]error),
	}

	var tenantIDs []domain.TenantID
	if pinned, err := tenantIDFromContext(ctx); err == nil {
		tenantIDs = []domain.TenantID{pinned}
	} else if sys, ok := m.store.(SystemStore); ok {
		var tenants []domain.Tenant
		if err := sys.System(ctx, func(sysRepos system.Repos) error {
			var listErr error
			tenants, listErr = sysRepos.Tenants.ListTenants(ctx)
			return listErr
		}); err != nil {
			m.log.Error("interactive session reaper: failed to list tenants", slog.String("error", err.Error()))
			res.ListError = err
			return res
		}
		for _, t := range tenants {
			if t.Status == domain.TenantStatusActive {
				tenantIDs = append(tenantIDs, t.ID)
			}
		}
	} else {
		tid, tidErr := tenantIDFromContext(ctx)
		if tidErr != nil {
			res.ListError = tidErr
			return res
		}
		tenantIDs = []domain.TenantID{tid}
	}

	for _, tenantID := range tenantIDs {
		if ctx.Err() != nil {
			res.ListError = ctx.Err()
			return res
		}
		var idleRows []domain.Session
		err := m.store.Read(ctx, tenantID, func(repos store.Repos) error {
			var listErr error
			idleRows, listErr = repos.Sessions.ListIdleSessions(ctx, now)
			return listErr
		})
		if err != nil {
			m.log.Error("interactive session reaper: failed to list idle sessions",
				slog.String("tenant_id", string(tenantID)),
				slog.String("error", err.Error()),
			)
			res.ListError = err
			continue
		}
		for _, sess := range idleRows {
			if ctx.Err() != nil {
				res.ListError = ctx.Err()
				return res
			}
			if err := m.hibernateOneIdleSession(ctx, tenantID, sess); err != nil {
				m.log.Error("interactive session reaper: failed to hibernate idle session",
					slog.String("tenant_id", string(tenantID)),
					slog.String("session_id", sess.ID.String()),
					slog.String("hatchet_run_id", sess.HatchetRunID),
					slog.String("error", err.Error()),
				)
				res.Errors[sess.ID.String()] = err
				continue
			}
			res.Hibernated = append(res.Hibernated, sess.ID.String())
		}
	}
	return res
}

func (m *InteractiveSessionManager) hibernateOneIdleSession(ctx context.Context, tenantID domain.TenantID, sess domain.Session) error {
	startTime := m.clock().UTC()
	sid := sess.ID.String()
	ckpt, err := m.hatchet.CheckpointLease(ctx, sid, sess.HatchetRunID, true)
	if err != nil {
		return fmt.Errorf("checkpoint lease: %w", err)
	}
	hibStatus := domain.SessionStatusHibernated
	empty := ""
	var (
		updated domain.Session
		hibEv   domain.SessionEvent
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sid, store.InteractiveSessionUpdate{
			Status:        &hibStatus,
			CheckpointRef: &ckpt.CheckpointRef,
			SandboxID:     &empty,
			BrokerURL:     &empty,
			Metadata:      map[string]any{"hibernation_reason": "idle_timeout"},
		})
		if txErr != nil {
			return txErr
		}
		hibEv, _ = repos.Sessions.AppendSessionEvent(ctx, sid, "hibernated", map[string]any{
			"type":          "hibernated",
			"sessionId":     updated.ACPSessionID,
			"checkpointRef": ckpt.CheckpointRef,
			"reason":        "idle_timeout",
		})
		return nil
	})
	if err != nil {
		return fmt.Errorf("update hibernated session: %w", err)
	}
	m.cancelActiveTurn(sid)
	if hibEv.Seq > 0 {
		m.broadcastEvent(sid, hibEv)
	}
	m.emitSpan(ctx, OTLPSpan{
		Name:      "interactive.session.hibernate",
		SessionID: sid,
		Principal: updated.OwnerPrincipal,
		Profile:   updated.Profile,
		Backend:   updated.Backend,
		Model:     updated.Model,
		StartTime: startTime,
		EndTime:   m.clock().UTC(),
		ExtraAttrs: map[string]any{
			"ao.checkpoint_ref": ckpt.CheckpointRef,
			"ao.reason":         "idle_timeout",
		},
	})
	m.log.Info("interactive session hibernated due to idle timeout",
		slog.String("tenant_id", string(tenantID)),
		slog.String("session_id", sid),
		slog.String("checkpoint_ref", ckpt.CheckpointRef),
	)
	return nil
}
