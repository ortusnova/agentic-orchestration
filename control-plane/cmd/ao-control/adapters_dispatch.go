package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/dispatcher"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// ---------------------------------------------------------------------------
// StoryLedger adapter connecting *store.Store -> internal/dispatcher
// ---------------------------------------------------------------------------

type storeStoryLedgerAdapter struct {
	store *store.Store

	mu             sync.RWMutex
	storyTenantMap map[string]domain.TenantID
}

func newStoreStoryLedgerAdapter(st *store.Store) *storeStoryLedgerAdapter {
	return &storeStoryLedgerAdapter{
		store:          st,
		storyTenantMap: make(map[string]domain.TenantID),
	}
}

func (a *storeStoryLedgerAdapter) rememberStoryTenant(storyID string, tenantID domain.TenantID) {
	if a == nil || storyID == "" || tenantID.IsEmpty() {
		return
	}
	a.mu.Lock()
	if a.storyTenantMap == nil {
		a.storyTenantMap = make(map[string]domain.TenantID)
	}
	a.storyTenantMap[storyID] = tenantID.Normalized()
	a.mu.Unlock()
}

func (a *storeStoryLedgerAdapter) lookupStoryTenant(storyID string) (domain.TenantID, bool) {
	if a == nil || storyID == "" {
		return "", false
	}
	a.mu.RLock()
	tid, ok := a.storyTenantMap[storyID]
	a.mu.RUnlock()
	return tid, ok
}

func (a *storeStoryLedgerAdapter) tenantsToScan(ctx context.Context) ([]domain.TenantID, error) {
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		tid := p.TenantID.Normalized()
		if err := tid.Validate(); err != nil {
			return nil, err
		}
		return []domain.TenantID{tid}, nil
	}
	var tenants []domain.Tenant
	if err := a.store.System(ctx, func(sys system.Repos) error {
		var listErr error
		tenants, listErr = sys.Tenants.ListTenants(ctx)
		return listErr
	}); err != nil {
		return nil, err
	}
	out := make([]domain.TenantID, 0, len(tenants))
	for _, t := range tenants {
		if t.Status == domain.TenantStatusActive {
			out = append(out, t.ID)
		}
	}
	return out, nil
}

func (a *storeStoryLedgerAdapter) resolveStoryTenant(ctx context.Context, storyID string) (domain.TenantID, error) {
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		tid := p.TenantID.Normalized()
		if err := tid.Validate(); err != nil {
			return "", err
		}
		return tid, nil
	}
	if tid, ok := a.lookupStoryTenant(storyID); ok && !tid.IsEmpty() {
		return tid, nil
	}
	tenants, err := a.tenantsToScan(ctx)
	if err != nil {
		return "", err
	}
	for _, tid := range tenants {
		found := false
		if err := a.store.Read(ctx, tid, func(repos store.Repos) error {
			if _, getErr := repos.Work.GetStory(ctx, storyID); getErr == nil {
				found = true
				return nil
			} else {
				var de *domain.Error
				if errors.As(getErr, &de) && de.Code == domain.ErrCodeNotFound {
					return nil
				}
				return getErr
			}
		}); err != nil {
			return "", err
		}
		if found {
			a.rememberStoryTenant(storyID, tid)
			return tid, nil
		}
	}
	return "", domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("story %q not found", storyID))
}

func (a *storeStoryLedgerAdapter) ListDispatchable(ctx context.Context) ([]dispatcher.StoryRecord, error) {
	tenants, err := a.tenantsToScan(ctx)
	if err != nil {
		return nil, err
	}
	var out []dispatcher.StoryRecord
	for _, tid := range tenants {
		if err := a.store.Read(ctx, tid, func(repos store.Repos) error {
			stories, listErr := repos.Work.ListStories(ctx, store.StoryFilter{Status: domain.StoryStatusApproved})
			if listErr != nil {
				return listErr
			}
			for _, st := range stories {
				if st.NeedsReapproval {
					continue
				}
				var audits []domain.ApprovalRecord
				if st.Status == domain.StoryStatusApproved {
					audits, _ = repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{
						StoryID: st.ID.String(),
						Limit:   1,
					})
				}
				a.rememberStoryTenant(st.ID.String(), tid)
				out = append(out, domainStoryToDispatcherRecord(tid, st, audits))
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (a *storeStoryLedgerAdapter) GetStoryForTenant(ctx context.Context, tenantID, storyID string) (dispatcher.StoryRecord, bool, error) {
	tid := domain.TenantID(tenantID).Normalized()
	if tid.IsEmpty() {
		return dispatcher.StoryRecord{}, false, nil
	}
	var (
		st     domain.Story
		audits []domain.ApprovalRecord
		found  bool
	)
	err := a.store.Read(ctx, tid, func(repos store.Repos) error {
		got, getErr := repos.Work.GetStory(ctx, storyID)
		if getErr != nil {
			var de *domain.Error
			if errors.As(getErr, &de) && de.Code == domain.ErrCodeNotFound {
				return nil
			}
			return getErr
		}
		st = got
		found = true
		if st.Status == domain.StoryStatusApproved && !st.NeedsReapproval {
			audits, _ = repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{
				StoryID: st.ID.String(),
				Limit:   1,
			})
		}
		return nil
	})
	if err != nil || !found {
		return dispatcher.StoryRecord{}, false, err
	}
	a.rememberStoryTenant(st.ID.String(), tid)
	return domainStoryToDispatcherRecord(tid, st, audits), true, nil
}

func (a *storeStoryLedgerAdapter) GetStory(ctx context.Context, storyID string) (dispatcher.StoryRecord, bool, error) {
	if tid := strings.TrimSpace(dispatcher.TenantIDFromContext(ctx)); tid != "" {
		return a.GetStoryForTenant(ctx, tid, storyID)
	}
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		return a.GetStoryForTenant(ctx, string(p.TenantID.Normalized()), storyID)
	}
	if tid, ok := a.lookupStoryTenant(storyID); ok && !tid.IsEmpty() {
		rec, found, err := a.GetStoryForTenant(ctx, string(tid), storyID)
		if err != nil || found {
			return rec, found, err
		}
	}
	tenants, err := a.tenantsToScan(ctx)
	if err != nil {
		return dispatcher.StoryRecord{}, false, err
	}
	for _, tid := range tenants {
		rec, found, err := a.GetStoryForTenant(ctx, string(tid), storyID)
		if err != nil || found {
			return rec, found, err
		}
	}
	return dispatcher.StoryRecord{}, false, nil
}

func (a *storeStoryLedgerAdapter) MarkDispatched(ctx context.Context, storyID, _ string, _ int) error {
	var tid domain.TenantID
	if ctxTid := strings.TrimSpace(dispatcher.TenantIDFromContext(ctx)); ctxTid != "" {
		tid = domain.TenantID(ctxTid).Normalized()
	} else {
		var err error
		tid, err = a.resolveStoryTenant(ctx, storyID)
		if err != nil {
			return err
		}
	}
	return a.store.WithTx(ctx, tid, func(repos store.Repos) error {
		_, updErr := repos.Work.UpdateStoryStatus(ctx, storyID, domain.StoryStatusRunning)
		return updErr
	})
}

func (a *storeStoryLedgerAdapter) RecordDispatchFailure(ctx context.Context, storyID, reason string) error {
	var tid domain.TenantID
	if ctxTid := strings.TrimSpace(dispatcher.TenantIDFromContext(ctx)); ctxTid != "" {
		tid = domain.TenantID(ctxTid).Normalized()
	} else {
		var err error
		tid, err = a.resolveStoryTenant(ctx, storyID)
		if err != nil {
			return err
		}
	}
	return a.store.WithTx(ctx, tid, func(repos store.Repos) error {
		_, _, createErr := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			Kind:     domain.AttentionKindEscalation,
			Category: domain.AttentionCategoryRuntime,
			Source:   "story-dispatcher",
			Severity: domain.SeverityMedium,
			Title:    "Story dispatch refused: " + storyID,
			Summary:  reason,
			DedupKey: "dispatch-failure:" + storyID,
		})
		return createErr
	})
}

func domainStoryToDispatcherRecord(tenantID domain.TenantID, s domain.Story, audits []domain.ApprovalRecord) dispatcher.StoryRecord {
	wcID := workclass.PresetAutonomousFeature
	if rawWC, ok := s.Metadata["workclass"].(string); ok && strings.TrimSpace(rawWC) != "" {
		wcID = strings.TrimSpace(rawWC)
	}
	rec := dispatcher.StoryRecord{
		TenantID:           string(tenantID),
		StoryID:            s.ID.String(),
		Title:              s.Title,
		Repository:         s.Repository,
		AcceptanceCriteria: strings.Join(s.AcceptanceCriteria, "\n"),
		ReviewMode:         s.ReviewMode,
		WorkClassID:        wcID,
		Status:             string(s.Status),
		GoalID:             s.EpicID.String(),
		ChangeID:           s.ChangeName,
		Labels:             map[string]string{"tenant_id": string(tenantID)},
	}
	if s.Status == domain.StoryStatusApproved && !s.NeedsReapproval && len(audits) > 0 && audits[0].Decision == domain.DecisionApprove {
		roles := make([]string, 0, len(audits[0].Roles))
		for _, r := range audits[0].Roles {
			roles = append(roles, string(r))
		}
		rec.HumanApproved = true
		rec.Approval = &dispatcher.ApprovalAttestation{
			ApprovedBy: audits[0].Principal,
			Roles:      roles,
			AuthMethod: string(audits[0].AuthMethod),
			AuditID:    fmt.Sprintf("%d", audits[0].ID),
			Status:     "approved",
		}
	}
	return rec
}

// tenantAwareTokenMinter binds dispatcher story attempt tokens to the owning
// story's verified TenantID so multi-tenant token mint/revoke stays fail-closed.
type tenantAwareTokenMinter struct {
	tokens dispatcher.TokenMinter
	ledger *storeStoryLedgerAdapter
}

func (m *tenantAwareTokenMinter) resolveTenantForJob(ctx context.Context, job string) string {
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		return string(p.TenantID.Normalized())
	}
	if m.ledger != nil && strings.TrimSpace(job) != "" {
		if tid, ok := m.ledger.lookupStoryTenant(job); ok && !tid.IsEmpty() {
			return string(tid)
		}
	}
	return ""
}

func (m *tenantAwareTokenMinter) Mint(ctx context.Context, req tokens.MintRequest) (tokens.MintResponse, error) {
	if strings.TrimSpace(req.TenantID) == "" {
		req.TenantID = m.resolveTenantForJob(ctx, req.Job)
	}
	return m.tokens.Mint(ctx, req)
}

func (m *tenantAwareTokenMinter) Revoke(ctx context.Context, req tokens.RevokeRequest) (tokens.RevokeResponse, error) {
	if strings.TrimSpace(req.TenantID) == "" {
		req.TenantID = m.resolveTenantForJob(ctx, req.Job)
	}
	return m.tokens.Revoke(ctx, req)
}
