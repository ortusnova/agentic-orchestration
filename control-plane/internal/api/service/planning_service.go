package service

import (
	"context"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// PlanningService is the transport-agnostic, DI-injectable core domain service
// governing planning reads/writes (goals, plan status, backlog reconciliation,
// inbox attention items, deliveries with forge sync state, workstreams, and
// project graph persistence snapshots).
type PlanningService struct {
	store store.TenantTxRunner
}

// NewPlanningService constructs a PlanningService backed by st.
func NewPlanningService(st store.TenantTxRunner) *PlanningService {
	return &PlanningService{store: st}
}

func (s *PlanningService) checkStore() error {
	if s == nil || s.store == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "planning store not configured")
	}
	return nil
}

// PlanStatusData bundles consistent tenant-scoped epics, stories, and
// delivered plan keys for plan status computation.
type PlanStatusData struct {
	Epics             []domain.Epic
	Stories           []domain.Story
	DeliveredPlanKeys map[string]struct{}
}

// InboxData bundles tenant-scoped attention items together with waiting Stage 2
// dependent story correlation indexed by blocker story ID / plan key.
type InboxData struct {
	Items            []domain.AttentionItem
	WaitingByBlocker map[string][]string
}

// DeliveriesWithSyncState bundles tenant-scoped deliveries and forge sync states.
type DeliveriesWithSyncState struct {
	Deliveries []domain.Delivery
	SyncStates []domain.ForgeSyncState
}

// ProjectGraphData bundles all tenant-scoped persistence rows required to build
// a project's MergedGraph.
type ProjectGraphData struct {
	Stories        []domain.Story
	Deliveries     []domain.Delivery
	Workstreams    []domain.Workstream
	AttentionItems []domain.AttentionItem
	Audits         []domain.ApprovalRecord
	Dependencies   []domain.StoryDependency
}

// ListGoals returns tenant-scoped Goals matching filter.
func (s *PlanningService) ListGoals(ctx context.Context, tid domain.TenantID, filter store.GoalFilter) ([]domain.Goal, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var goals []domain.Goal
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		goals, err = repos.Execution.ListGoals(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return goals, nil
}

// LoadPlanStatusData loads epics, stories, and delivered plan keys within a
// single consistent tenant read transaction.
func (s *PlanningService) LoadPlanStatusData(
	ctx context.Context,
	tid domain.TenantID,
	project string,
	changeFilter string,
) (PlanStatusData, error) {
	if err := s.checkStore(); err != nil {
		return PlanStatusData{}, err
	}
	proj := strings.TrimSpace(project)
	change := strings.TrimSpace(changeFilter)
	var out PlanStatusData
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var readErr error
		if out.Epics, readErr = repos.Work.ListEpics(ctx, store.EpicFilter{Project: proj}); readErr != nil {
			return readErr
		}
		if out.Stories, readErr = repos.Work.ListStories(ctx, store.StoryFilter{
			Project:    proj,
			ChangeName: change,
			Limit:      2000,
		}); readErr != nil {
			return readErr
		}
		out.DeliveredPlanKeys, readErr = repos.Execution.DeliveredPlanKeys(ctx, proj)
		return readErr
	}); err != nil {
		return PlanStatusData{}, err
	}
	return out, nil
}

// ReconcileProjectBacklog atomically reads a project's BacklogSnapshot, builds
// backlog attention items via buildItems, and reconciles them in one tenant tx.
func (s *PlanningService) ReconcileProjectBacklog(
	ctx context.Context,
	tid domain.TenantID,
	project string,
	buildItems func(BacklogSnapshot) ([]domain.AttentionItem, error),
) (BacklogSnapshot, error) {
	if err := s.checkStore(); err != nil {
		return BacklogSnapshot{}, err
	}
	var snap BacklogSnapshot
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var txErr error
		snap, txErr = LoadBacklogSnapshotFromRepos(ctx, repos, project)
		if txErr != nil {
			return txErr
		}
		var items []domain.AttentionItem
		if buildItems != nil {
			items, txErr = buildItems(snap)
			if txErr != nil {
				return txErr
			}
		}
		_, txErr = repos.Execution.ReconcileBacklogItems(ctx, project, items)
		return txErr
	}); err != nil {
		return BacklogSnapshot{}, err
	}
	return snap, nil
}

// ListInboxData returns tenant-scoped attention items matching filter together
// with waiting Stage 2 story correlations for project.
func (s *PlanningService) ListInboxData(
	ctx context.Context,
	tid domain.TenantID,
	filter store.AttentionFilter,
	project string,
) (InboxData, error) {
	if err := s.checkStore(); err != nil {
		return InboxData{}, err
	}
	var out InboxData
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var readErr error
		out.Items, readErr = repos.Execution.ListAttentionItems(ctx, filter)
		if readErr != nil {
			return readErr
		}
		out.WaitingByBlocker = LoadWaitingStoriesByBlockerFromRepos(ctx, repos, project)
		return nil
	}); err != nil {
		return InboxData{}, err
	}
	return out, nil
}

// CreateInboxItem persists a tenant-scoped attention item atomically.
func (s *PlanningService) CreateInboxItem(
	ctx context.Context,
	tid domain.TenantID,
	item domain.AttentionItem,
) (domain.AttentionItem, bool, error) {
	if err := s.checkStore(); err != nil {
		return domain.AttentionItem{}, false, err
	}
	var (
		out     domain.AttentionItem
		created bool
	)
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var txErr error
		out, created, txErr = repos.Execution.CreateAttentionItem(ctx, item)
		return txErr
	}); err != nil {
		return domain.AttentionItem{}, false, err
	}
	return out, created, nil
}

// ListDeliveriesWithSyncState lists deliveries matching filter alongside forge
// sync states for filter.Repository within one consistent read transaction.
func (s *PlanningService) ListDeliveriesWithSyncState(
	ctx context.Context,
	tid domain.TenantID,
	filter store.DeliveryFilter,
) (DeliveriesWithSyncState, error) {
	if err := s.checkStore(); err != nil {
		return DeliveriesWithSyncState{}, err
	}
	var out DeliveriesWithSyncState
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var readErr error
		if out.Deliveries, readErr = repos.Execution.ListDeliveries(ctx, filter); readErr != nil {
			return readErr
		}
		out.SyncStates, readErr = repos.Forge.ListForgeSyncStates(ctx, "", filter.Repository)
		return readErr
	}); err != nil {
		return DeliveriesWithSyncState{}, err
	}
	return out, nil
}

// ListWorkstreams returns tenant-scoped Workstreams matching filter.
func (s *PlanningService) ListWorkstreams(
	ctx context.Context,
	tid domain.TenantID,
	filter store.WorkstreamFilter,
) ([]domain.Workstream, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var list []domain.Workstream
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		list, err = repos.Execution.ListWorkstreams(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return list, nil
}

// ListTenantProjectsAndRepos lists all tenant-scoped catalog projects and
// repositories in one consistent read transaction.
func (s *PlanningService) ListTenantProjectsAndRepos(
	ctx context.Context,
	tid domain.TenantID,
) ([]domain.ProjectRecord, []domain.RepositoryRecord, error) {
	if err := s.checkStore(); err != nil {
		return nil, nil, err
	}
	var (
		projects []domain.ProjectRecord
		repoList []domain.RepositoryRecord
	)
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		projects, err = repos.Catalog.ListProjects(ctx, store.ProjectFilter{})
		if err != nil {
			return err
		}
		repoList, err = repos.Catalog.ListRepositories(ctx, store.RepositoryFilter{})
		return err
	}); err != nil {
		return nil, nil, err
	}
	return projects, repoList, nil
}

// LoadProjectGraphData reads all tenant-scoped stories, deliveries,
// workstreams, open attention items, approval audits, and optional story
// dependencies needed to compute a project's MergedGraph.
func (s *PlanningService) LoadProjectGraphData(
	ctx context.Context,
	tid domain.TenantID,
	projectSlug string,
	includeDependencies bool,
) (ProjectGraphData, error) {
	if err := s.checkStore(); err != nil {
		return ProjectGraphData{}, err
	}
	var out ProjectGraphData
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var readErr error
		if out.Stories, readErr = repos.Work.ListStories(ctx, store.StoryFilter{Project: projectSlug, Limit: 2000}); readErr != nil {
			return readErr
		}
		if out.Deliveries, readErr = repos.Execution.ListDeliveries(ctx, store.DeliveryFilter{Project: projectSlug, Limit: 200}); readErr != nil {
			return readErr
		}
		if out.Workstreams, readErr = repos.Execution.ListWorkstreams(ctx, store.WorkstreamFilter{Project: projectSlug}); readErr != nil {
			return readErr
		}
		if out.AttentionItems, readErr = repos.Execution.ListAttentionItems(ctx, store.AttentionFilter{Project: projectSlug, IncludeResolved: false}); readErr != nil {
			return readErr
		}
		if out.Audits, readErr = repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{Limit: 2000}); readErr != nil {
			return readErr
		}
		if includeDependencies {
			if deps, depErr := repos.Work.ListStoryDependencies(ctx, ""); depErr == nil {
				out.Dependencies = deps
			}
		}
		return nil
	}); err != nil {
		return ProjectGraphData{}, err
	}
	return out, nil
}
