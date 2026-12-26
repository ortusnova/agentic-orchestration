package service

import (
	"context"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// CatalogService is the transport-agnostic, DI-injectable core domain service
// governing tenant-scoped WorkstreamFlows, Projects, Repositories, WorkClasses,
// ProviderRoutes, UsageRecords, and QuotaWindows.
type CatalogService struct {
	store            store.TenantTxRunner
	workClassCatalog *workclass.Catalog
}

// NewCatalogService constructs a CatalogService backed by st and baseCatalog.
func NewCatalogService(st store.TenantTxRunner, baseCatalog *workclass.Catalog) *CatalogService {
	return &CatalogService{
		store:            st,
		workClassCatalog: baseCatalog,
	}
}

func (s *CatalogService) checkStore() error {
	if s == nil || s.store == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "catalog store not configured")
	}
	return nil
}

// ListFlows returns tenant-scoped WorkstreamFlows matching filter.
func (s *CatalogService) ListFlows(ctx context.Context, tid domain.TenantID, filter store.WorkstreamFlowFilter) ([]domain.WorkstreamFlow, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var out []domain.WorkstreamFlow
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.ListFlows(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// CreateFlow validates and creates a tenant-scoped WorkstreamFlow.
func (s *CatalogService) CreateFlow(ctx context.Context, tid domain.TenantID, flow domain.WorkstreamFlow) (domain.WorkstreamFlow, error) {
	if err := s.checkStore(); err != nil {
		return domain.WorkstreamFlow{}, err
	}
	var out domain.WorkstreamFlow
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.CreateFlow(ctx, flow)
		return err
	}); err != nil {
		return domain.WorkstreamFlow{}, err
	}
	return out, nil
}

// GetFlow fetches a tenant-scoped WorkstreamFlow by ID.
func (s *CatalogService) GetFlow(ctx context.Context, tid domain.TenantID, id string) (domain.WorkstreamFlow, error) {
	if err := s.checkStore(); err != nil {
		return domain.WorkstreamFlow{}, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.WorkstreamFlow{}, domain.NewError(domain.ErrCodeValidation, "flow id is required")
	}
	var out domain.WorkstreamFlow
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.GetFlow(ctx, id)
		return err
	}); err != nil {
		return domain.WorkstreamFlow{}, err
	}
	return out, nil
}

// UpdateFlow updates an existing tenant-scoped WorkstreamFlow.
func (s *CatalogService) UpdateFlow(ctx context.Context, tid domain.TenantID, flow domain.WorkstreamFlow) (domain.WorkstreamFlow, error) {
	if err := s.checkStore(); err != nil {
		return domain.WorkstreamFlow{}, err
	}
	flow.ID = strings.TrimSpace(flow.ID)
	if flow.ID == "" {
		return domain.WorkstreamFlow{}, domain.NewError(domain.ErrCodeValidation, "flow id is required")
	}
	var out domain.WorkstreamFlow
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.UpdateFlow(ctx, flow)
		return err
	}); err != nil {
		return domain.WorkstreamFlow{}, err
	}
	return out, nil
}

// DeleteFlow removes a tenant-scoped WorkstreamFlow by ID.
func (s *CatalogService) DeleteFlow(ctx context.Context, tid domain.TenantID, id string) (bool, error) {
	if err := s.checkStore(); err != nil {
		return false, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return false, domain.NewError(domain.ErrCodeValidation, "flow id is required")
	}
	var deleted bool
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		deleted, err = repos.Catalog.DeleteFlow(ctx, id)
		return err
	}); err != nil {
		return false, err
	}
	return deleted, nil
}

// ListProjects returns tenant-scoped Projects matching filter.
func (s *CatalogService) ListProjects(ctx context.Context, tid domain.TenantID, filter store.ProjectFilter) ([]domain.ProjectRecord, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var out []domain.ProjectRecord
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.ListProjects(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// CreateProject validates and creates a tenant-scoped Project.
func (s *CatalogService) CreateProject(ctx context.Context, tid domain.TenantID, rec domain.ProjectRecord) (domain.ProjectRecord, error) {
	if err := s.checkStore(); err != nil {
		return domain.ProjectRecord{}, err
	}
	var out domain.ProjectRecord
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.CreateProject(ctx, rec)
		return err
	}); err != nil {
		return domain.ProjectRecord{}, err
	}
	return out, nil
}

// GetProject fetches a tenant-scoped Project by ID.
func (s *CatalogService) GetProject(ctx context.Context, tid domain.TenantID, id string) (domain.ProjectRecord, error) {
	if err := s.checkStore(); err != nil {
		return domain.ProjectRecord{}, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.ProjectRecord{}, domain.NewError(domain.ErrCodeValidation, "project id is required")
	}
	var out domain.ProjectRecord
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.GetProject(ctx, id)
		return err
	}); err != nil {
		return domain.ProjectRecord{}, err
	}
	return out, nil
}

// UpdateProject updates an existing tenant-scoped Project.
func (s *CatalogService) UpdateProject(ctx context.Context, tid domain.TenantID, rec domain.ProjectRecord) (domain.ProjectRecord, error) {
	if err := s.checkStore(); err != nil {
		return domain.ProjectRecord{}, err
	}
	rec.ID = strings.TrimSpace(rec.ID)
	if rec.ID == "" {
		return domain.ProjectRecord{}, domain.NewError(domain.ErrCodeValidation, "project id is required")
	}
	var out domain.ProjectRecord
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.UpdateProject(ctx, rec)
		return err
	}); err != nil {
		return domain.ProjectRecord{}, err
	}
	return out, nil
}

// DeleteProject removes a tenant-scoped Project by ID.
func (s *CatalogService) DeleteProject(ctx context.Context, tid domain.TenantID, id string) (bool, error) {
	if err := s.checkStore(); err != nil {
		return false, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return false, domain.NewError(domain.ErrCodeValidation, "project id is required")
	}
	var deleted bool
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		deleted, err = repos.Catalog.DeleteProject(ctx, id)
		return err
	}); err != nil {
		return false, err
	}
	return deleted, nil
}

// ListRepositories returns tenant-scoped Repositories matching filter.
func (s *CatalogService) ListRepositories(ctx context.Context, tid domain.TenantID, filter store.RepositoryFilter) ([]domain.RepositoryRecord, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var out []domain.RepositoryRecord
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.ListRepositories(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// CreateRepository validates and creates a tenant-scoped Repository.
func (s *CatalogService) CreateRepository(ctx context.Context, tid domain.TenantID, rec domain.RepositoryRecord) (domain.RepositoryRecord, error) {
	if err := s.checkStore(); err != nil {
		return domain.RepositoryRecord{}, err
	}
	var out domain.RepositoryRecord
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.CreateRepository(ctx, rec)
		return err
	}); err != nil {
		return domain.RepositoryRecord{}, err
	}
	return out, nil
}

// GetRepository fetches a tenant-scoped Repository by ID.
func (s *CatalogService) GetRepository(ctx context.Context, tid domain.TenantID, id string) (domain.RepositoryRecord, error) {
	if err := s.checkStore(); err != nil {
		return domain.RepositoryRecord{}, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.RepositoryRecord{}, domain.NewError(domain.ErrCodeValidation, "repository id is required")
	}
	var out domain.RepositoryRecord
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.GetRepository(ctx, id)
		return err
	}); err != nil {
		return domain.RepositoryRecord{}, err
	}
	return out, nil
}

// UpdateRepository updates an existing tenant-scoped Repository.
func (s *CatalogService) UpdateRepository(ctx context.Context, tid domain.TenantID, rec domain.RepositoryRecord) (domain.RepositoryRecord, error) {
	if err := s.checkStore(); err != nil {
		return domain.RepositoryRecord{}, err
	}
	rec.ID = strings.TrimSpace(rec.ID)
	if rec.ID == "" {
		return domain.RepositoryRecord{}, domain.NewError(domain.ErrCodeValidation, "repository id is required")
	}
	var out domain.RepositoryRecord
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.UpdateRepository(ctx, rec)
		return err
	}); err != nil {
		return domain.RepositoryRecord{}, err
	}
	return out, nil
}

// DeleteRepository removes a tenant-scoped Repository by ID.
func (s *CatalogService) DeleteRepository(ctx context.Context, tid domain.TenantID, id string) (bool, error) {
	if err := s.checkStore(); err != nil {
		return false, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return false, domain.NewError(domain.ErrCodeValidation, "repository id is required")
	}
	var deleted bool
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		deleted, err = repos.Catalog.DeleteRepository(ctx, id)
		return err
	}); err != nil {
		return false, err
	}
	return deleted, nil
}

// ListWorkClasses returns tenant-scoped WorkClass overlays matching filter.
func (s *CatalogService) ListWorkClasses(ctx context.Context, tid domain.TenantID, filter store.WorkClassFilter) ([]domain.WorkClassRecord, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var out []domain.WorkClassRecord
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.ListWorkClasses(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// CreateWorkClass validates policy fail-closed and creates a tenant WorkClass overlay.
func (s *CatalogService) CreateWorkClass(ctx context.Context, tid domain.TenantID, rec domain.WorkClassRecord) (domain.WorkClassRecord, error) {
	if err := s.checkStore(); err != nil {
		return domain.WorkClassRecord{}, err
	}
	if err := ValidateWorkClassRecordPolicy(s.workClassCatalog, rec.Name, rec.ConfigJSON); err != nil {
		return domain.WorkClassRecord{}, err
	}
	var out domain.WorkClassRecord
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.CreateWorkClass(ctx, rec)
		return err
	}); err != nil {
		return domain.WorkClassRecord{}, err
	}
	return out, nil
}

// GetWorkClass fetches a tenant-scoped WorkClass overlay by ID.
func (s *CatalogService) GetWorkClass(ctx context.Context, tid domain.TenantID, id string) (domain.WorkClassRecord, error) {
	if err := s.checkStore(); err != nil {
		return domain.WorkClassRecord{}, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.WorkClassRecord{}, domain.NewError(domain.ErrCodeValidation, "workclass id is required")
	}
	var out domain.WorkClassRecord
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.GetWorkClass(ctx, id)
		return err
	}); err != nil {
		return domain.WorkClassRecord{}, err
	}
	return out, nil
}

// UpdateWorkClass validates policy fail-closed and updates a tenant WorkClass overlay.
func (s *CatalogService) UpdateWorkClass(ctx context.Context, tid domain.TenantID, rec domain.WorkClassRecord) (domain.WorkClassRecord, error) {
	if err := s.checkStore(); err != nil {
		return domain.WorkClassRecord{}, err
	}
	rec.ID = strings.TrimSpace(rec.ID)
	if rec.ID == "" {
		return domain.WorkClassRecord{}, domain.NewError(domain.ErrCodeValidation, "workclass id is required")
	}
	if err := ValidateWorkClassRecordPolicy(s.workClassCatalog, rec.Name, rec.ConfigJSON); err != nil {
		return domain.WorkClassRecord{}, err
	}
	var out domain.WorkClassRecord
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.UpdateWorkClass(ctx, rec)
		return err
	}); err != nil {
		return domain.WorkClassRecord{}, err
	}
	return out, nil
}

// DeleteWorkClass removes a tenant-scoped WorkClass overlay by ID.
func (s *CatalogService) DeleteWorkClass(ctx context.Context, tid domain.TenantID, id string) (bool, error) {
	if err := s.checkStore(); err != nil {
		return false, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return false, domain.NewError(domain.ErrCodeValidation, "workclass id is required")
	}
	var deleted bool
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		deleted, err = repos.Catalog.DeleteWorkClass(ctx, id)
		return err
	}); err != nil {
		return false, err
	}
	return deleted, nil
}

// ListProviderRoutes returns tenant-scoped ProviderRoutes matching filter.
func (s *CatalogService) ListProviderRoutes(ctx context.Context, tid domain.TenantID, filter store.ProviderRouteFilter) ([]domain.ProviderRoute, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var out []domain.ProviderRoute
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.ListProviderRoutes(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// CreateProviderRoute validates and creates a tenant-scoped ProviderRoute.
func (s *CatalogService) CreateProviderRoute(ctx context.Context, tid domain.TenantID, rec domain.ProviderRoute) (domain.ProviderRoute, error) {
	if err := s.checkStore(); err != nil {
		return domain.ProviderRoute{}, err
	}
	var out domain.ProviderRoute
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Catalog.CreateProviderRoute(ctx, rec)
		return err
	}); err != nil {
		return domain.ProviderRoute{}, err
	}
	return out, nil
}

// DeleteProviderRoute removes a tenant-scoped ProviderRoute by ID.
func (s *CatalogService) DeleteProviderRoute(ctx context.Context, tid domain.TenantID, id string) (bool, error) {
	if err := s.checkStore(); err != nil {
		return false, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return false, domain.NewError(domain.ErrCodeValidation, "provider route id is required")
	}
	var deleted bool
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		deleted, err = repos.Catalog.DeleteProviderRoute(ctx, id)
		return err
	}); err != nil {
		return false, err
	}
	return deleted, nil
}

// ListUsage returns tenant-scoped UsageRecords and their aggregate totals.
func (s *CatalogService) ListUsage(ctx context.Context, tid domain.TenantID, filter store.UsageFilter) ([]domain.UsageRecord, store.UsageAggregate, error) {
	if err := s.checkStore(); err != nil {
		return nil, store.UsageAggregate{}, err
	}
	var (
		records []domain.UsageRecord
		agg     store.UsageAggregate
	)
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		records, err = repos.Metering.ListUsage(ctx, filter)
		if err != nil {
			return err
		}
		agg, err = repos.Metering.AggregateUsage(ctx, filter)
		return err
	}); err != nil {
		return nil, store.UsageAggregate{}, err
	}
	return records, agg, nil
}

// RecordUsage appends an immutable tenant-scoped UsageRecord.
func (s *CatalogService) RecordUsage(ctx context.Context, tid domain.TenantID, rec domain.UsageRecord) (domain.UsageRecord, error) {
	if err := s.checkStore(); err != nil {
		return domain.UsageRecord{}, err
	}
	var out domain.UsageRecord
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Metering.RecordUsage(ctx, rec)
		return err
	}); err != nil {
		return domain.UsageRecord{}, err
	}
	return out, nil
}

// ListQuotas returns tenant-scoped QuotaWindows matching filter.
func (s *CatalogService) ListQuotas(ctx context.Context, tid domain.TenantID, filter store.QuotaWindowFilter) ([]domain.QuotaWindow, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var out []domain.QuotaWindow
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Metering.ListQuotaWindows(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// UpsertQuota creates or updates a tenant-scoped QuotaWindow.
func (s *CatalogService) UpsertQuota(ctx context.Context, tid domain.TenantID, q domain.QuotaWindow) (domain.QuotaWindow, error) {
	if err := s.checkStore(); err != nil {
		return domain.QuotaWindow{}, err
	}
	var out domain.QuotaWindow
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		out, err = repos.Metering.UpsertQuotaWindow(ctx, q)
		return err
	}); err != nil {
		return domain.QuotaWindow{}, err
	}
	return out, nil
}
