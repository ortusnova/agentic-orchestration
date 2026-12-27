package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

var (
	// ErrForgeRepoNotBound reports that a webhook repository is not registered
	// in any active tenant catalog.
	ErrForgeRepoNotBound = errors.New("forge repository not bound to any active tenant")
	// ErrForgeRepoAmbiguous reports that a webhook repository is registered
	// under multiple active tenants without per-tenant webhook secrets.
	ErrForgeRepoAmbiguous = errors.New("forge repository registered under multiple active tenants")
)

// ForgeSyncService is the transport-agnostic, DI-injectable core domain service
// governing forge sync state persistence, webhook event deduplication, merged
// PR delivery recording, and tenant repository catalog routing.
type ForgeSyncService struct {
	store    store.TenantTxRunner
	sysStore SystemStore
}

// NewForgeSyncService constructs a ForgeSyncService backed by st and an
// optional SystemStore. If sys is nil and st implements SystemStore, st is
// used as the SystemStore automatically.
func NewForgeSyncService(st store.TenantTxRunner, sys SystemStore) *ForgeSyncService {
	if sys == nil && st != nil {
		if candidate, ok := st.(SystemStore); ok {
			sys = candidate
		}
	}
	return &ForgeSyncService{
		store:    st,
		sysStore: sys,
	}
}

func (s *ForgeSyncService) checkStore() error {
	if s == nil || s.store == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "forge sync store not configured")
	}
	return nil
}

// HasSystemStore reports whether cross-tenant catalog enumeration is available.
func (s *ForgeSyncService) HasSystemStore() bool {
	return s != nil && s.sysStore != nil
}

// RecordedDeliveries summarizes deliveries persisted in a single transaction.
type RecordedDeliveries struct {
	Recorded        []domain.Delivery
	CreatedPlanKeys []string
}

// ResolveTenantForRepository resolves the unique active tenant whose catalog
// contains repository repo for forgeKind. Fails closed with ErrForgeRepoNotBound
// or ErrForgeRepoAmbiguous when zero or multiple tenants match.
func (s *ForgeSyncService) ResolveTenantForRepository(
	ctx context.Context,
	forgeKind domain.ForgeKind,
	repo string,
) (domain.TenantID, error) {
	if err := s.checkStore(); err != nil {
		return "", err
	}
	if s.sysStore == nil {
		return "", domain.NewError(domain.ErrCodeFailedPrecondition, "system store not configured")
	}
	cleanRepo := strings.TrimSpace(repo)
	if cleanRepo == "" {
		return "", fmt.Errorf("%w: missing repository slug", ErrForgeRepoNotBound)
	}
	var tenants []domain.Tenant
	if err := s.sysStore.System(ctx, func(sys system.Repos) error {
		var listErr error
		tenants, listErr = sys.Tenants.ListTenants(ctx)
		return listErr
	}); err != nil {
		return "", err
	}

	var matched domain.TenantID
	for _, t := range tenants {
		if t.Status != domain.TenantStatusActive {
			continue
		}
		found := false
		if err := s.store.Read(ctx, t.ID, func(repos store.Repos) error {
			recs, listErr := repos.Catalog.ListRepositories(ctx, store.RepositoryFilter{Limit: 1000})
			if listErr != nil {
				return listErr
			}
			for _, rec := range recs {
				if rec.ForgeKind != "" && rec.ForgeKind != forgeKind {
					continue
				}
				if strings.EqualFold(strings.TrimSpace(rec.Slug), cleanRepo) {
					found = true
					return nil
				}
			}
			return nil
		}); err != nil {
			return "", err
		}
		if found {
			if !matched.IsEmpty() {
				return "", fmt.Errorf("%w: repository %q", ErrForgeRepoAmbiguous, cleanRepo)
			}
			matched = t.ID
		}
	}
	if matched.IsEmpty() {
		return "", fmt.Errorf("%w: repository %q", ErrForgeRepoNotBound, cleanRepo)
	}
	return matched, nil
}

// RecordWebhookEvent inserts an append-only webhook event receipt for
// deduplication, returning true if the event is new.
func (s *ForgeSyncService) RecordWebhookEvent(
	ctx context.Context,
	tid domain.TenantID,
	ev domain.ForgeWebhookEvent,
) (bool, error) {
	if err := s.checkStore(); err != nil {
		return false, err
	}
	var isNew bool
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var txErr error
		isNew, txErr = repos.Forge.RecordWebhookEvent(ctx, ev)
		return txErr
	}); err != nil {
		return false, err
	}
	return isNew, nil
}

// RecordWebhookDeliveries atomically records attributed webhook deliveries and
// updates the webhook receipt metadata on forge_sync_state (strictly NEVER
// advancing CursorUpdatedAt or LastPRNumber).
func (s *ForgeSyncService) RecordWebhookDeliveries(
	ctx context.Context,
	tid domain.TenantID,
	deliveries []domain.Delivery,
	forgeKind domain.ForgeKind,
	repo string,
	deliveryID string,
	now time.Time,
) (RecordedDeliveries, error) {
	if err := s.checkStore(); err != nil {
		return RecordedDeliveries{}, err
	}
	var out RecordedDeliveries
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		out.Recorded = make([]domain.Delivery, 0, len(deliveries))
		out.CreatedPlanKeys = nil
		for _, d := range deliveries {
			rec, created, recErr := repos.Execution.RecordDelivery(ctx, d)
			if recErr != nil {
				return recErr
			}
			out.Recorded = append(out.Recorded, rec)
			if created {
				out.CreatedPlanKeys = append(out.CreatedPlanKeys, d.PlanKey)
			}
		}
		_, updErr := repos.Forge.UpdateForgeSyncState(ctx, store.ForgeSyncUpdate{
			ForgeKind:      forgeKind,
			Repository:     repo,
			LastDeliveryID: &deliveryID,
			LastWebhookAt:  &now,
			SyncedDelta:    len(out.CreatedPlanKeys),
		})
		return updErr
	}); err != nil {
		return RecordedDeliveries{}, err
	}
	return out, nil
}

// RecordPollDeliveries atomically persists all deliveries attributed from one
// polled merged PR.
func (s *ForgeSyncService) RecordPollDeliveries(
	ctx context.Context,
	tid domain.TenantID,
	deliveries []domain.Delivery,
) (RecordedDeliveries, error) {
	if err := s.checkStore(); err != nil {
		return RecordedDeliveries{}, err
	}
	var out RecordedDeliveries
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		out.Recorded = make([]domain.Delivery, 0, len(deliveries))
		out.CreatedPlanKeys = nil
		for _, d := range deliveries {
			rec, created, recErr := repos.Execution.RecordDelivery(ctx, d)
			if recErr != nil {
				return recErr
			}
			out.Recorded = append(out.Recorded, rec)
			if created {
				out.CreatedPlanKeys = append(out.CreatedPlanKeys, d.PlanKey)
			}
		}
		return nil
	}); err != nil {
		return RecordedDeliveries{}, err
	}
	return out, nil
}

// GetSyncState loads forge_sync_state for (kind, repo) in tid.
// Returns (state, true, nil) when found or (zero, false, nil) on ErrCodeNotFound.
func (s *ForgeSyncService) GetSyncState(
	ctx context.Context,
	tid domain.TenantID,
	kind domain.ForgeKind,
	repo string,
) (domain.ForgeSyncState, bool, error) {
	if err := s.checkStore(); err != nil {
		return domain.ForgeSyncState{}, false, err
	}
	var state domain.ForgeSyncState
	err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var getErr error
		state, getErr = repos.Forge.GetForgeSyncState(ctx, kind, repo)
		return getErr
	})
	if err != nil {
		if domain.IsCode(err, domain.ErrCodeNotFound) {
			return domain.ForgeSyncState{}, false, nil
		}
		return domain.ForgeSyncState{}, false, err
	}
	return state, true, nil
}

// UpdateSyncState updates forge_sync_state within a tenant transaction.
func (s *ForgeSyncService) UpdateSyncState(
	ctx context.Context,
	tid domain.TenantID,
	upd store.ForgeSyncUpdate,
) (domain.ForgeSyncState, error) {
	if err := s.checkStore(); err != nil {
		return domain.ForgeSyncState{}, err
	}
	var state domain.ForgeSyncState
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var updErr error
		state, updErr = repos.Forge.UpdateForgeSyncState(ctx, upd)
		return updErr
	}); err != nil {
		return domain.ForgeSyncState{}, err
	}
	return state, nil
}

// ListSyncStates returns forge_sync_state rows for tid matching kind and repo.
func (s *ForgeSyncService) ListSyncStates(
	ctx context.Context,
	tid domain.TenantID,
	kind domain.ForgeKind,
	repo string,
) ([]domain.ForgeSyncState, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var states []domain.ForgeSyncState
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var listErr error
		states, listErr = repos.Forge.ListForgeSyncStates(ctx, kind, repo)
		return listErr
	}); err != nil {
		return nil, err
	}
	return states, nil
}

// ListActiveTenants enumerates all active tenants from the system store for
// multi-tenant background poll sweeps.
func (s *ForgeSyncService) ListActiveTenants(ctx context.Context) ([]domain.Tenant, error) {
	if s == nil || s.sysStore == nil {
		return nil, domain.NewError(domain.ErrCodeFailedPrecondition, "system store not configured")
	}
	var all []domain.Tenant
	if err := s.sysStore.System(ctx, func(sysRepos system.Repos) error {
		var listErr error
		all, listErr = sysRepos.Tenants.ListTenants(ctx)
		return listErr
	}); err != nil {
		return nil, err
	}
	active := make([]domain.Tenant, 0, len(all))
	for _, t := range all {
		if t.Status == domain.TenantStatusActive {
			active = append(active, t)
		}
	}
	return active, nil
}

// ListTenantRepositories returns all catalog repository records registered for tid.
func (s *ForgeSyncService) ListTenantRepositories(
	ctx context.Context,
	tid domain.TenantID,
) ([]domain.RepositoryRecord, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var rows []domain.RepositoryRecord
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var listErr error
		rows, listErr = repos.Catalog.ListRepositories(ctx, store.RepositoryFilter{})
		return listErr
	}); err != nil {
		return nil, err
	}
	return rows, nil
}
