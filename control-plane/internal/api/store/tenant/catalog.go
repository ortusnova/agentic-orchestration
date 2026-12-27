package tenant

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// WorkstreamFlowFilter filters ListFlows queries.
type WorkstreamFlowFilter struct {
	EnabledOnly bool
	WorkClass   string
	Limit       int
}

// ProjectFilter filters ListProjects queries.
type ProjectFilter struct {
	Limit int
}

// RepositoryFilter filters ListRepositories queries.
type RepositoryFilter struct {
	ProjectID string
	ForgeKind domain.ForgeKind
	Limit     int
}

// WorkClassFilter filters ListWorkClasses queries.
type WorkClassFilter struct {
	EnabledOnly bool
	Limit       int
}

// ProviderRouteFilter filters ListProviderRoutes queries.
type ProviderRouteFilter struct {
	Alias       string
	Provider    string
	EnabledOnly bool
	Limit       int
}

// CatalogRepo is the tenant-scoped repository for WorkstreamFlow,
// ProjectRecord, RepositoryRecord, and WorkClassRecord entities.
type CatalogRepo struct {
	repoBase
}

// CreateFlow validates and inserts a tenant-scoped WorkstreamFlow.
func (r *CatalogRepo) CreateFlow(ctx context.Context, flow domain.WorkstreamFlow) (domain.WorkstreamFlow, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.WorkstreamFlow{}, err
	}
	if err := flow.Validate(); err != nil {
		return domain.WorkstreamFlow{}, err
	}
	id := flow.ID.Normalized().String()
	if id == "" {
		id = "flow-" + randomHex(6)
	}
	slug := strings.TrimSpace(flow.Slug)

	var existingID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM workstream_flows WHERE tenant_id = ? AND (id = ? OR slug = ?)"),
		tid, id, slug,
	).Scan(&existingID)
	if err == nil {
		return domain.WorkstreamFlow{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("workstream flow %q (slug %q) already exists", id, slug))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.WorkstreamFlow{}, fmt.Errorf("check flow conflict: %w", err)
	}

	stepsJSON, err := marshalJSONSlice(flow.Steps)
	if err != nil {
		return domain.WorkstreamFlow{}, err
	}
	gatesJSON, err := marshalJSONSlice(flow.Gates)
	if err != nil {
		return domain.WorkstreamFlow{}, err
	}
	metaJSON, err := marshalJSONObj(flow.Metadata)
	if err != nil {
		return domain.WorkstreamFlow{}, err
	}
	nowEpoch := timeToEpoch(r.now())
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO workstream_flows (
				tenant_id, id, slug, name, description, workclass,
				steps_json, gates_json, default_budget_usd, enabled,
				metadata_json, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		tid,
		id,
		slug,
		strings.TrimSpace(flow.Name),
		strings.TrimSpace(flow.Description),
		strings.TrimSpace(flow.WorkClass),
		stepsJSON,
		gatesJSON,
		flow.DefaultBudgetUSD,
		boolToInt(flow.Enabled),
		metaJSON,
		nowEpoch,
		nowEpoch,
	); err != nil {
		return domain.WorkstreamFlow{}, fmt.Errorf("insert workstream_flow %q: %w", id, err)
	}
	return r.GetFlow(ctx, id)
}

// GetFlow fetches a tenant-scoped WorkstreamFlow by ID.
func (r *CatalogRepo) GetFlow(ctx context.Context, id string) (domain.WorkstreamFlow, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.WorkstreamFlow{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, slug, name, description, workclass, steps_json, gates_json,
				default_budget_usd, enabled, metadata_json, created_at, updated_at
			FROM workstream_flows WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	flow, err := scanWorkstreamFlow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WorkstreamFlow{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("workstream flow %q not found", id))
	}
	return flow, err
}

// GetFlowBySlug fetches a tenant-scoped WorkstreamFlow by slug.
func (r *CatalogRepo) GetFlowBySlug(ctx context.Context, slug string) (domain.WorkstreamFlow, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.WorkstreamFlow{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, slug, name, description, workclass, steps_json, gates_json,
				default_budget_usd, enabled, metadata_json, created_at, updated_at
			FROM workstream_flows WHERE tenant_id = ? AND slug = ?
		`),
		tid, strings.TrimSpace(slug),
	)
	flow, err := scanWorkstreamFlow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WorkstreamFlow{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("workstream flow slug %q not found", slug))
	}
	return flow, err
}

// ListFlows returns tenant-scoped WorkstreamFlows ordered by slug ASC, id ASC.
func (r *CatalogRepo) ListFlows(ctx context.Context, filter WorkstreamFlowFilter) ([]domain.WorkstreamFlow, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if filter.EnabledOnly {
		clauses = append(clauses, "enabled = 1")
	}
	if wc := strings.TrimSpace(filter.WorkClass); wc != "" {
		clauses = append(clauses, "workclass = ?")
		args = append(args, wc)
	}
	limit := normalizeCatalogLimit(filter.Limit)
	query := `
		SELECT id, slug, name, description, workclass, steps_json, gates_json,
			default_budget_usd, enabled, metadata_json, created_at, updated_at
		FROM workstream_flows
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY slug ASC, id ASC LIMIT ?`
	args = append(args, limit)

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list workstream_flows: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]domain.WorkstreamFlow, 0)
	for rows.Next() {
		f, scanErr := scanWorkstreamFlow(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan workstream_flow: %w", scanErr)
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// UpdateFlow validates and replaces a tenant-scoped WorkstreamFlow by ID.
func (r *CatalogRepo) UpdateFlow(ctx context.Context, flow domain.WorkstreamFlow) (domain.WorkstreamFlow, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.WorkstreamFlow{}, err
	}
	id := flow.ID.Normalized().String()
	if id == "" {
		return domain.WorkstreamFlow{}, domain.NewError(domain.ErrCodeValidation, "flow id is required")
	}
	if err := flow.Validate(); err != nil {
		return domain.WorkstreamFlow{}, err
	}
	if _, err := r.GetFlow(ctx, id); err != nil {
		return domain.WorkstreamFlow{}, err
	}
	slug := strings.TrimSpace(flow.Slug)
	var conflictID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM workstream_flows WHERE tenant_id = ? AND slug = ? AND id <> ?"),
		tid, slug, id,
	).Scan(&conflictID)
	if err == nil {
		return domain.WorkstreamFlow{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("workstream flow slug %q already in use by %q", slug, conflictID))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.WorkstreamFlow{}, fmt.Errorf("check flow slug conflict: %w", err)
	}

	stepsJSON, err := marshalJSONSlice(flow.Steps)
	if err != nil {
		return domain.WorkstreamFlow{}, err
	}
	gatesJSON, err := marshalJSONSlice(flow.Gates)
	if err != nil {
		return domain.WorkstreamFlow{}, err
	}
	metaJSON, err := marshalJSONObj(flow.Metadata)
	if err != nil {
		return domain.WorkstreamFlow{}, err
	}
	nowEpoch := timeToEpoch(r.now())
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE workstream_flows
			SET slug = ?, name = ?, description = ?, workclass = ?,
				steps_json = ?, gates_json = ?, default_budget_usd = ?,
				enabled = ?, metadata_json = ?, updated_at = ?
			WHERE tenant_id = ? AND id = ?
		`),
		slug,
		strings.TrimSpace(flow.Name),
		strings.TrimSpace(flow.Description),
		strings.TrimSpace(flow.WorkClass),
		stepsJSON,
		gatesJSON,
		flow.DefaultBudgetUSD,
		boolToInt(flow.Enabled),
		metaJSON,
		nowEpoch,
		tid,
		id,
	); err != nil {
		return domain.WorkstreamFlow{}, fmt.Errorf("update workstream_flow %q: %w", id, err)
	}
	return r.GetFlow(ctx, id)
}

// DeleteFlow deletes a tenant-scoped WorkstreamFlow by ID.
func (r *CatalogRepo) DeleteFlow(ctx context.Context, id string) (bool, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return false, err
	}
	res, err := r.dbtx.ExecContext(
		ctx,
		r.rebind("DELETE FROM workstream_flows WHERE tenant_id = ? AND id = ?"),
		tid, strings.TrimSpace(id),
	)
	if err != nil {
		return false, fmt.Errorf("delete workstream_flow %q: %w", id, err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// CreateProject validates and inserts a tenant-scoped ProjectRecord.
func (r *CatalogRepo) CreateProject(ctx context.Context, proj domain.ProjectRecord) (domain.ProjectRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ProjectRecord{}, err
	}
	if err := proj.Validate(); err != nil {
		return domain.ProjectRecord{}, err
	}
	id := proj.ID.Normalized().String()
	if id == "" {
		id = "proj-" + randomHex(6)
	}
	slug := strings.TrimSpace(proj.Slug)

	var existingID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM projects WHERE tenant_id = ? AND (id = ? OR slug = ?)"),
		tid, id, slug,
	).Scan(&existingID)
	if err == nil {
		return domain.ProjectRecord{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("project %q (slug %q) already exists", id, slug))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.ProjectRecord{}, fmt.Errorf("check project conflict: %w", err)
	}

	nowEpoch := timeToEpoch(r.now())
	metaJSON, err := marshalJSONObj(proj.Metadata)
	if err != nil {
		return domain.ProjectRecord{}, err
	}
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO projects (
				tenant_id, id, slug, name, description, default_branch,
				spec_store_path, metadata_json, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		tid,
		id,
		slug,
		strings.TrimSpace(proj.Name),
		strings.TrimSpace(proj.Description),
		strings.TrimSpace(proj.DefaultBranch),
		strings.TrimSpace(proj.SpecStorePath),
		metaJSON,
		nowEpoch,
		nowEpoch,
	); err != nil {
		return domain.ProjectRecord{}, fmt.Errorf("insert project %q: %w", id, err)
	}
	return r.GetProject(ctx, id)
}

// GetProject fetches a tenant-scoped ProjectRecord by ID.
func (r *CatalogRepo) GetProject(ctx context.Context, id string) (domain.ProjectRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ProjectRecord{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, slug, name, description, default_branch, spec_store_path,
				metadata_json, created_at, updated_at
			FROM projects WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	proj, err := scanProjectRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ProjectRecord{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("project %q not found", id))
	}
	return proj, err
}

// GetProjectBySlug fetches a tenant-scoped ProjectRecord by slug.
func (r *CatalogRepo) GetProjectBySlug(ctx context.Context, slug string) (domain.ProjectRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ProjectRecord{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, slug, name, description, default_branch, spec_store_path,
				metadata_json, created_at, updated_at
			FROM projects WHERE tenant_id = ? AND slug = ?
		`),
		tid, strings.TrimSpace(slug),
	)
	proj, err := scanProjectRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ProjectRecord{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("project slug %q not found", slug))
	}
	return proj, err
}

// ListProjects returns tenant-scoped ProjectRecords ordered by slug ASC, id ASC.
func (r *CatalogRepo) ListProjects(ctx context.Context, filter ProjectFilter) ([]domain.ProjectRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	limit := normalizeCatalogLimit(filter.Limit)
	rows, err := r.dbtx.QueryContext(
		ctx,
		r.rebind(`
			SELECT id, slug, name, description, default_branch, spec_store_path,
				metadata_json, created_at, updated_at
			FROM projects
			WHERE tenant_id = ?
			ORDER BY slug ASC, id ASC LIMIT ?
		`),
		tid, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list projects: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]domain.ProjectRecord, 0)
	for rows.Next() {
		p, scanErr := scanProjectRecord(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan project: %w", scanErr)
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// UpdateProject validates and replaces a tenant-scoped ProjectRecord by ID.
func (r *CatalogRepo) UpdateProject(ctx context.Context, proj domain.ProjectRecord) (domain.ProjectRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ProjectRecord{}, err
	}
	id := proj.ID.Normalized().String()
	if id == "" {
		return domain.ProjectRecord{}, domain.NewError(domain.ErrCodeValidation, "project id is required")
	}
	if err := proj.Validate(); err != nil {
		return domain.ProjectRecord{}, err
	}
	if _, err := r.GetProject(ctx, id); err != nil {
		return domain.ProjectRecord{}, err
	}
	slug := strings.TrimSpace(proj.Slug)
	var conflictID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM projects WHERE tenant_id = ? AND slug = ? AND id <> ?"),
		tid, slug, id,
	).Scan(&conflictID)
	if err == nil {
		return domain.ProjectRecord{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("project slug %q already in use by %q", slug, conflictID))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.ProjectRecord{}, fmt.Errorf("check project slug conflict: %w", err)
	}
	metaJSON, err := marshalJSONObj(proj.Metadata)
	if err != nil {
		return domain.ProjectRecord{}, err
	}
	nowEpoch := timeToEpoch(r.now())
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE projects
			SET slug = ?, name = ?, description = ?, default_branch = ?,
				spec_store_path = ?, metadata_json = ?, updated_at = ?
			WHERE tenant_id = ? AND id = ?
		`),
		slug, strings.TrimSpace(proj.Name), strings.TrimSpace(proj.Description),
		strings.TrimSpace(proj.DefaultBranch), strings.TrimSpace(proj.SpecStorePath),
		metaJSON, nowEpoch, tid, id,
	); err != nil {
		return domain.ProjectRecord{}, fmt.Errorf("update project %q: %w", id, err)
	}
	return r.GetProject(ctx, id)
}

// DeleteProject deletes a tenant-scoped ProjectRecord (cascading tenant repositories).
func (r *CatalogRepo) DeleteProject(ctx context.Context, id string) (bool, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return false, err
	}
	res, err := r.dbtx.ExecContext(
		ctx,
		r.rebind("DELETE FROM projects WHERE tenant_id = ? AND id = ?"),
		tid, strings.TrimSpace(id),
	)
	if err != nil {
		return false, fmt.Errorf("delete project %q: %w", id, err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// CreateRepository validates and inserts a tenant-scoped RepositoryRecord bound
// to a ProjectRecord owned by the same tenant.
func (r *CatalogRepo) CreateRepository(ctx context.Context, repo domain.RepositoryRecord) (domain.RepositoryRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.RepositoryRecord{}, err
	}
	if err := repo.Validate(); err != nil {
		return domain.RepositoryRecord{}, err
	}
	projectID := repo.ProjectID.Normalized().String()
	if _, err := r.GetProject(ctx, projectID); err != nil {
		return domain.RepositoryRecord{}, err
	}
	id := repo.ID.Normalized().String()
	if id == "" {
		id = "repo-" + randomHex(6)
	}
	fk := domain.ForgeKind(strings.ToLower(strings.TrimSpace(string(repo.ForgeKind))))
	slug := strings.TrimSpace(repo.Slug)

	var existingID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM repositories WHERE tenant_id = ? AND (id = ? OR (forge_kind = ? AND slug = ?))"),
		tid, id, string(fk), slug,
	).Scan(&existingID)
	if err == nil {
		return domain.RepositoryRecord{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("repository %q (%s:%s) already exists", id, fk, slug))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.RepositoryRecord{}, fmt.Errorf("check repository conflict: %w", err)
	}

	metaJSON, err := marshalJSONObj(repo.Metadata)
	if err != nil {
		return domain.RepositoryRecord{}, err
	}
	nowEpoch := timeToEpoch(r.now())
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO repositories (
				tenant_id, id, project_id, forge_kind, slug, default_branch,
				metadata_json, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		tid,
		id,
		projectID,
		string(fk),
		slug,
		strings.TrimSpace(repo.DefaultBranch),
		metaJSON,
		nowEpoch,
		nowEpoch,
	); err != nil {
		return domain.RepositoryRecord{}, fmt.Errorf("insert repository %q: %w", id, err)
	}
	return r.GetRepository(ctx, id)
}

// GetRepository fetches a tenant-scoped RepositoryRecord by ID.
func (r *CatalogRepo) GetRepository(ctx context.Context, id string) (domain.RepositoryRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.RepositoryRecord{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, project_id, forge_kind, slug, default_branch,
				metadata_json, created_at, updated_at
			FROM repositories WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	rec, err := scanRepositoryRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.RepositoryRecord{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("repository %q not found", id))
	}
	return rec, err
}

// ListRepositories returns tenant-scoped RepositoryRecords ordered by slug ASC, id ASC.
func (r *CatalogRepo) ListRepositories(ctx context.Context, filter RepositoryFilter) ([]domain.RepositoryRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if pid := strings.TrimSpace(filter.ProjectID); pid != "" {
		clauses = append(clauses, "project_id = ?")
		args = append(args, pid)
	}
	if fk := strings.ToLower(strings.TrimSpace(string(filter.ForgeKind))); fk != "" {
		clauses = append(clauses, "forge_kind = ?")
		args = append(args, fk)
	}
	limit := normalizeCatalogLimit(filter.Limit)
	query := `
		SELECT id, project_id, forge_kind, slug, default_branch,
			metadata_json, created_at, updated_at
		FROM repositories
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY slug ASC, id ASC LIMIT ?`
	args = append(args, limit)

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list repositories: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]domain.RepositoryRecord, 0)
	for rows.Next() {
		rec, scanErr := scanRepositoryRecord(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan repository: %w", scanErr)
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// UpdateRepository validates and replaces a tenant-scoped RepositoryRecord by ID.
func (r *CatalogRepo) UpdateRepository(ctx context.Context, repo domain.RepositoryRecord) (domain.RepositoryRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.RepositoryRecord{}, err
	}
	id := repo.ID.Normalized().String()
	if id == "" {
		return domain.RepositoryRecord{}, domain.NewError(domain.ErrCodeValidation, "repository id is required")
	}
	if err := repo.Validate(); err != nil {
		return domain.RepositoryRecord{}, err
	}
	if _, err := r.GetRepository(ctx, id); err != nil {
		return domain.RepositoryRecord{}, err
	}
	projectID := repo.ProjectID.Normalized().String()
	if _, err := r.GetProject(ctx, projectID); err != nil {
		return domain.RepositoryRecord{}, err
	}
	fk := domain.ForgeKind(strings.ToLower(strings.TrimSpace(string(repo.ForgeKind))))
	slug := strings.TrimSpace(repo.Slug)
	var conflictID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM repositories WHERE tenant_id = ? AND forge_kind = ? AND slug = ? AND id <> ?"),
		tid, string(fk), slug, id,
	).Scan(&conflictID)
	if err == nil {
		return domain.RepositoryRecord{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("repository %s:%s already in use by %q", fk, slug, conflictID))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.RepositoryRecord{}, fmt.Errorf("check repository conflict: %w", err)
	}
	metaJSON, err := marshalJSONObj(repo.Metadata)
	if err != nil {
		return domain.RepositoryRecord{}, err
	}
	nowEpoch := timeToEpoch(r.now())
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE repositories
			SET project_id = ?, forge_kind = ?, slug = ?, default_branch = ?,
				metadata_json = ?, updated_at = ?
			WHERE tenant_id = ? AND id = ?
		`),
		projectID, string(fk), slug, strings.TrimSpace(repo.DefaultBranch),
		metaJSON, nowEpoch, tid, id,
	); err != nil {
		return domain.RepositoryRecord{}, fmt.Errorf("update repository %q: %w", id, err)
	}
	return r.GetRepository(ctx, id)
}

// DeleteRepository deletes a tenant-scoped RepositoryRecord by ID.
func (r *CatalogRepo) DeleteRepository(ctx context.Context, id string) (bool, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return false, err
	}
	res, err := r.dbtx.ExecContext(
		ctx,
		r.rebind("DELETE FROM repositories WHERE tenant_id = ? AND id = ?"),
		tid, strings.TrimSpace(id),
	)
	if err != nil {
		return false, fmt.Errorf("delete repository %q: %w", id, err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// CreateWorkClass validates and inserts a tenant-scoped WorkClassRecord.
func (r *CatalogRepo) CreateWorkClass(ctx context.Context, wc domain.WorkClassRecord) (domain.WorkClassRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.WorkClassRecord{}, err
	}
	if err := wc.Validate(); err != nil {
		return domain.WorkClassRecord{}, err
	}
	id := strings.TrimSpace(wc.ID)
	if id == "" {
		id = "wc-" + randomHex(6)
	}
	name := strings.TrimSpace(wc.Name)
	cfgJSON := strings.TrimSpace(wc.ConfigJSON)
	if cfgJSON == "" {
		cfgJSON = "{}"
	}

	var existingID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM workclasses WHERE tenant_id = ? AND (id = ? OR name = ?)"),
		tid, id, name,
	).Scan(&existingID)
	if err == nil {
		return domain.WorkClassRecord{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("workclass %q (name %q) already exists", id, name))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.WorkClassRecord{}, fmt.Errorf("check workclass conflict: %w", err)
	}

	nowEpoch := timeToEpoch(r.now())
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO workclasses (
				tenant_id, id, name, description, config_json, enabled, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		`),
		tid,
		id,
		name,
		strings.TrimSpace(wc.Description),
		cfgJSON,
		boolToInt(wc.Enabled),
		nowEpoch,
		nowEpoch,
	); err != nil {
		return domain.WorkClassRecord{}, fmt.Errorf("insert workclass %q: %w", id, err)
	}
	return r.GetWorkClass(ctx, id)
}

// GetWorkClass fetches a tenant-scoped WorkClassRecord by ID.
func (r *CatalogRepo) GetWorkClass(ctx context.Context, id string) (domain.WorkClassRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.WorkClassRecord{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, name, description, config_json, enabled, created_at, updated_at
			FROM workclasses WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	rec, err := scanWorkClassRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WorkClassRecord{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("workclass %q not found", id))
	}
	return rec, err
}

// GetWorkClassByName fetches a tenant-scoped WorkClassRecord by name.
func (r *CatalogRepo) GetWorkClassByName(ctx context.Context, name string) (domain.WorkClassRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.WorkClassRecord{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, name, description, config_json, enabled, created_at, updated_at
			FROM workclasses WHERE tenant_id = ? AND name = ?
		`),
		tid, strings.TrimSpace(name),
	)
	rec, err := scanWorkClassRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WorkClassRecord{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("workclass %q not found", name))
	}
	return rec, err
}

// ListWorkClasses returns tenant-scoped WorkClassRecords ordered by name ASC, id ASC.
func (r *CatalogRepo) ListWorkClasses(ctx context.Context, filter WorkClassFilter) ([]domain.WorkClassRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if filter.EnabledOnly {
		clauses = append(clauses, "enabled = 1")
	}
	limit := normalizeCatalogLimit(filter.Limit)
	query := `
		SELECT id, name, description, config_json, enabled, created_at, updated_at
		FROM workclasses
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY name ASC, id ASC LIMIT ?`
	args = append(args, limit)

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list workclasses: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]domain.WorkClassRecord, 0)
	for rows.Next() {
		rec, scanErr := scanWorkClassRecord(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan workclass: %w", scanErr)
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// UpdateWorkClass validates and replaces a tenant-scoped WorkClassRecord by ID.
func (r *CatalogRepo) UpdateWorkClass(ctx context.Context, wc domain.WorkClassRecord) (domain.WorkClassRecord, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.WorkClassRecord{}, err
	}
	id := strings.TrimSpace(wc.ID)
	if id == "" {
		return domain.WorkClassRecord{}, domain.NewError(domain.ErrCodeValidation, "workclass id is required")
	}
	if err := wc.Validate(); err != nil {
		return domain.WorkClassRecord{}, err
	}
	if _, err := r.GetWorkClass(ctx, id); err != nil {
		return domain.WorkClassRecord{}, err
	}
	name := strings.TrimSpace(wc.Name)
	cfgJSON := strings.TrimSpace(wc.ConfigJSON)
	if cfgJSON == "" {
		cfgJSON = "{}"
	}
	var conflictID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM workclasses WHERE tenant_id = ? AND name = ? AND id <> ?"),
		tid, name, id,
	).Scan(&conflictID)
	if err == nil {
		return domain.WorkClassRecord{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("workclass name %q already in use by %q", name, conflictID))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.WorkClassRecord{}, fmt.Errorf("check workclass conflict: %w", err)
	}
	nowEpoch := timeToEpoch(r.now())
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE workclasses
			SET name = ?, description = ?, config_json = ?, enabled = ?, updated_at = ?
			WHERE tenant_id = ? AND id = ?
		`),
		name, strings.TrimSpace(wc.Description), cfgJSON, boolToInt(wc.Enabled), nowEpoch, tid, id,
	); err != nil {
		return domain.WorkClassRecord{}, fmt.Errorf("update workclass %q: %w", id, err)
	}
	return r.GetWorkClass(ctx, id)
}

// DeleteWorkClass deletes a tenant-scoped WorkClassRecord by ID.
func (r *CatalogRepo) DeleteWorkClass(ctx context.Context, id string) (bool, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return false, err
	}
	res, err := r.dbtx.ExecContext(
		ctx,
		r.rebind("DELETE FROM workclasses WHERE tenant_id = ? AND id = ?"),
		tid, strings.TrimSpace(id),
	)
	if err != nil {
		return false, fmt.Errorf("delete workclass %q: %w", id, err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// CreateProviderRoute validates and inserts a tenant-scoped ProviderRoute.
func (r *CatalogRepo) CreateProviderRoute(ctx context.Context, route domain.ProviderRoute) (domain.ProviderRoute, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ProviderRoute{}, err
	}
	if err := route.Validate(); err != nil {
		return domain.ProviderRoute{}, err
	}
	id := route.ID.Normalized().String()
	if id == "" {
		id = "pr-" + randomHex(6)
	}
	alias := strings.TrimSpace(route.Alias)
	provider := strings.TrimSpace(route.Provider)
	model := strings.TrimSpace(route.Model)
	bm := strings.ToLower(strings.TrimSpace(route.BillingMode))
	if bm == "" {
		bm = "api"
	}
	var existingID string
	err = r.dbtx.QueryRowContext(
		ctx,
		r.rebind("SELECT id FROM provider_routes WHERE tenant_id = ? AND (id = ? OR (alias = ? AND provider = ? AND model = ?))"),
		tid, id, alias, provider, model,
	).Scan(&existingID)
	if err == nil {
		return domain.ProviderRoute{}, domain.NewError(domain.ErrCodeConflict, fmt.Sprintf("provider route %q already exists", id))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.ProviderRoute{}, fmt.Errorf("check provider route conflict: %w", err)
	}
	metaJSON, err := marshalJSONObj(route.Metadata)
	if err != nil {
		return domain.ProviderRoute{}, err
	}
	nowEpoch := timeToEpoch(r.now())
	if _, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			INSERT INTO provider_routes (
				tenant_id, id, alias, provider, model, billing_mode, priority,
				enabled, fallback_alias, metadata_json, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`),
		tid, id, alias, provider, model, bm, route.Priority, boolToInt(route.Enabled),
		strings.TrimSpace(route.FallbackAlias), metaJSON, nowEpoch, nowEpoch,
	); err != nil {
		return domain.ProviderRoute{}, fmt.Errorf("insert provider_route %q: %w", id, err)
	}
	return r.GetProviderRoute(ctx, id)
}

// GetProviderRoute fetches a tenant-scoped ProviderRoute by ID.
func (r *CatalogRepo) GetProviderRoute(ctx context.Context, id string) (domain.ProviderRoute, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.ProviderRoute{}, err
	}
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT id, alias, provider, model, billing_mode, priority, enabled,
				fallback_alias, metadata_json, created_at, updated_at
			FROM provider_routes WHERE tenant_id = ? AND id = ?
		`),
		tid, strings.TrimSpace(id),
	)
	rec, err := scanProviderRoute(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ProviderRoute{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("provider route %q not found", id))
	}
	return rec, err
}

// ListProviderRoutes lists tenant-scoped ProviderRoutes ordered by alias ASC, priority ASC, id ASC.
func (r *CatalogRepo) ListProviderRoutes(ctx context.Context, filter ProviderRouteFilter) ([]domain.ProviderRoute, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	clauses := []string{"tenant_id = ?"}
	args := []any{tid}
	if a := strings.TrimSpace(filter.Alias); a != "" {
		clauses = append(clauses, "alias = ?")
		args = append(args, a)
	}
	if p := strings.TrimSpace(filter.Provider); p != "" {
		clauses = append(clauses, "provider = ?")
		args = append(args, p)
	}
	if filter.EnabledOnly {
		clauses = append(clauses, "enabled = 1")
	}
	limit := normalizeCatalogLimit(filter.Limit)
	query := `
		SELECT id, alias, provider, model, billing_mode, priority, enabled,
			fallback_alias, metadata_json, created_at, updated_at
		FROM provider_routes
		WHERE ` + strings.Join(clauses, " AND ") + `
		ORDER BY alias ASC, priority ASC, id ASC LIMIT ?`
	args = append(args, limit)
	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list provider_routes: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]domain.ProviderRoute, 0)
	for rows.Next() {
		rec, scanErr := scanProviderRoute(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan provider_route: %w", scanErr)
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// DeleteProviderRoute deletes a tenant-scoped ProviderRoute by ID.
func (r *CatalogRepo) DeleteProviderRoute(ctx context.Context, id string) (bool, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return false, err
	}
	res, err := r.dbtx.ExecContext(
		ctx,
		r.rebind("DELETE FROM provider_routes WHERE tenant_id = ? AND id = ?"),
		tid, strings.TrimSpace(id),
	)
	if err != nil {
		return false, fmt.Errorf("delete provider_route %q: %w", id, err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func scanProviderRoute(sc scanner) (domain.ProviderRoute, error) {
	var rec domain.ProviderRoute
	var enabled int
	var metaRaw string
	var createdEpoch, updatedEpoch float64
	if err := sc.Scan(
		&rec.ID, &rec.Alias, &rec.Provider, &rec.Model, &rec.BillingMode, &rec.Priority,
		&enabled, &rec.FallbackAlias, &metaRaw, &createdEpoch, &updatedEpoch,
	); err != nil {
		return domain.ProviderRoute{}, err
	}
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.ProviderRoute{}, fmt.Errorf("decode provider_route metadata: %w", err)
	}
	rec.Enabled = enabled != 0
	rec.Metadata = meta
	rec.CreatedAt = epochToTime(createdEpoch)
	rec.UpdatedAt = epochToTime(updatedEpoch)
	return rec, nil
}

func normalizeCatalogLimit(limit int) int {
	if limit <= 0 || limit > 1000 {
		return 200
	}
	return limit
}

func scanWorkstreamFlow(sc scanner) (domain.WorkstreamFlow, error) {
	var f domain.WorkstreamFlow
	var stepsRaw, gatesRaw, metaRaw string
	var enabled int
	var createdEpoch, updatedEpoch float64
	if err := sc.Scan(
		&f.ID, &f.Slug, &f.Name, &f.Description, &f.WorkClass,
		&stepsRaw, &gatesRaw, &f.DefaultBudgetUSD, &enabled,
		&metaRaw, &createdEpoch, &updatedEpoch,
	); err != nil {
		return domain.WorkstreamFlow{}, err
	}
	steps, err := unmarshalJSONSlice[domain.FlowStep](stepsRaw)
	if err != nil {
		return domain.WorkstreamFlow{}, fmt.Errorf("decode workstream_flow steps: %w", err)
	}
	gates, err := unmarshalJSONSlice[domain.FlowGate](gatesRaw)
	if err != nil {
		return domain.WorkstreamFlow{}, fmt.Errorf("decode workstream_flow gates: %w", err)
	}
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.WorkstreamFlow{}, fmt.Errorf("decode workstream_flow metadata: %w", err)
	}
	f.Steps = steps
	f.Gates = gates
	f.Enabled = enabled != 0
	f.Metadata = meta
	f.CreatedAt = epochToTime(createdEpoch)
	f.UpdatedAt = epochToTime(updatedEpoch)
	return f, nil
}

func scanProjectRecord(sc scanner) (domain.ProjectRecord, error) {
	var p domain.ProjectRecord
	var metaRaw string
	var createdEpoch, updatedEpoch float64
	if err := sc.Scan(
		&p.ID, &p.Slug, &p.Name, &p.Description, &p.DefaultBranch, &p.SpecStorePath,
		&metaRaw, &createdEpoch, &updatedEpoch,
	); err != nil {
		return domain.ProjectRecord{}, err
	}
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.ProjectRecord{}, fmt.Errorf("decode project metadata: %w", err)
	}
	p.Metadata = meta
	p.CreatedAt = epochToTime(createdEpoch)
	p.UpdatedAt = epochToTime(updatedEpoch)
	return p, nil
}

func scanRepositoryRecord(sc scanner) (domain.RepositoryRecord, error) {
	var rec domain.RepositoryRecord
	var forgeKind, metaRaw string
	var createdEpoch, updatedEpoch float64
	if err := sc.Scan(
		&rec.ID, &rec.ProjectID, &forgeKind, &rec.Slug, &rec.DefaultBranch,
		&metaRaw, &createdEpoch, &updatedEpoch,
	); err != nil {
		return domain.RepositoryRecord{}, err
	}
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.RepositoryRecord{}, fmt.Errorf("decode repository metadata: %w", err)
	}
	rec.ForgeKind = domain.ForgeKind(forgeKind)
	rec.Metadata = meta
	rec.CreatedAt = epochToTime(createdEpoch)
	rec.UpdatedAt = epochToTime(updatedEpoch)
	return rec, nil
}

func scanWorkClassRecord(sc scanner) (domain.WorkClassRecord, error) {
	var rec domain.WorkClassRecord
	var enabled int
	var createdEpoch, updatedEpoch float64
	if err := sc.Scan(
		&rec.ID, &rec.Name, &rec.Description, &rec.ConfigJSON,
		&enabled, &createdEpoch, &updatedEpoch,
	); err != nil {
		return domain.WorkClassRecord{}, err
	}
	rec.Enabled = enabled != 0
	rec.CreatedAt = epochToTime(createdEpoch)
	rec.UpdatedAt = epochToTime(updatedEpoch)
	return rec, nil
}
