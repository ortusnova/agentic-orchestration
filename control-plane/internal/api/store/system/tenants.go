package system

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// TenantRepo manages global tenants and tenant_memberships rows inside a
// Store.System unit of work.
type TenantRepo struct {
	db      DBTX
	dialect Dialect
	nowFn   func() time.Time
}

func (r *TenantRepo) now() time.Time {
	if r.nowFn == nil {
		return time.Now().UTC()
	}
	return r.nowFn().UTC()
}

func (r *TenantRepo) checkDB() error {
	if r == nil || r.db == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "system tenant repository database handle is nil")
	}
	return nil
}

// UpsertTenant creates or updates a tenant in the global tenants table.
func (r *TenantRepo) UpsertTenant(ctx context.Context, t domain.Tenant) (domain.Tenant, error) {
	if err := r.checkDB(); err != nil {
		return domain.Tenant{}, err
	}
	id := t.ID.Normalized()
	if err := id.Validate(); err != nil {
		return domain.Tenant{}, err
	}
	slug := strings.TrimSpace(t.Slug)
	if slug == "" {
		slug = string(id)
	}
	name := strings.TrimSpace(t.Name)
	if name == "" {
		name = slug
	}
	status := domain.TenantStatus(strings.TrimSpace(string(t.Status)))
	if status == "" {
		status = domain.TenantStatusActive
	}
	if !domain.IsValidTenantStatus(status) {
		return domain.Tenant{}, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid tenant status %q", status))
	}

	createdAt := r.now()
	if !t.CreatedAt.IsZero() {
		createdAt = t.CreatedAt.UTC()
	}

	query := rebind(r.dialect, `
		INSERT INTO tenants (id, slug, name, status, is_platform_admin, created_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			slug = EXCLUDED.slug,
			name = EXCLUDED.name,
			status = EXCLUDED.status
	`)
	if _, err := r.db.ExecContext(ctx, query, string(id), slug, name, string(status), boolParam(r.dialect, t.IsPlatformAdmin), timeToEpoch(createdAt)); err != nil {
		return domain.Tenant{}, fmt.Errorf("upsert tenant %q: %w", id, err)
	}
	return r.GetTenant(ctx, id)
}

// GetPlatformAdminTenant returns the sole immutable is_platform_admin=true
// superadmin platform tenant, or domain.ErrCodeNotFound if not yet installed.
func (r *TenantRepo) GetPlatformAdminTenant(ctx context.Context) (domain.Tenant, error) {
	if err := r.checkDB(); err != nil {
		return domain.Tenant{}, err
	}
	var (
		idStr           string
		slug            string
		name            string
		statusStr       string
		isPlatformAdmin bool
		createdEpoch    float64
	)
	query := `SELECT id, slug, name, status, is_platform_admin, created_at FROM tenants WHERE is_platform_admin = 1 LIMIT 1`
	if r.dialect == DialectPostgres {
		query = `SELECT id, slug, name, status, is_platform_admin, created_at FROM tenants WHERE is_platform_admin = TRUE LIMIT 1`
	}
	err := r.db.QueryRowContext(ctx, query).Scan(&idStr, &slug, &name, &statusStr, &isPlatformAdmin, &createdEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Tenant{}, domain.NewError(domain.ErrCodeNotFound, "superadmin platform tenant not installed")
	}
	if err != nil {
		return domain.Tenant{}, fmt.Errorf("get platform admin tenant: %w", err)
	}
	return domain.Tenant{
		ID:              domain.TenantID(idStr),
		Slug:            slug,
		Name:            name,
		Status:          domain.TenantStatus(statusStr),
		IsPlatformAdmin: isPlatformAdmin,
		CreatedAt:       epochToTime(createdEpoch),
	}, nil
}

// ProvisionPlatformAdminTenant atomically creates the sole immutable
// is_platform_admin=true superadmin platform tenant and an optional initial
// admin membership. Returns domain.ErrCodeConflict if a platform admin tenant
// already exists.
func (r *TenantRepo) ProvisionPlatformAdminTenant(ctx context.Context, t domain.Tenant, initialAdmin *domain.TenantMembership) (domain.Tenant, error) {
	if err := r.checkDB(); err != nil {
		return domain.Tenant{}, err
	}
	if existing, err := r.GetPlatformAdminTenant(ctx); err == nil {
		return domain.Tenant{}, domain.NewError(
			domain.ErrCodeConflict,
			fmt.Sprintf("superadmin platform tenant %q is already installed", existing.ID),
		)
	} else if !domain.IsCode(err, domain.ErrCodeNotFound) {
		return domain.Tenant{}, err
	}

	id := t.ID.Normalized()
	if err := id.Validate(); err != nil {
		return domain.Tenant{}, err
	}
	slug := strings.TrimSpace(t.Slug)
	if slug == "" {
		slug = string(id)
	}
	name := strings.TrimSpace(t.Name)
	if name == "" {
		name = slug
	}
	createdAt := r.now()
	if !t.CreatedAt.IsZero() {
		createdAt = t.CreatedAt.UTC()
	}

	insertQuery := rebind(r.dialect, `
		INSERT INTO tenants (id, slug, name, status, is_platform_admin, created_at)
		VALUES (?, ?, ?, ?, ?, ?)
	`)
	if _, err := r.db.ExecContext(
		ctx,
		insertQuery,
		string(id),
		slug,
		name,
		string(domain.TenantStatusActive),
		boolParam(r.dialect, true),
		timeToEpoch(createdAt),
	); err != nil {
		return domain.Tenant{}, fmt.Errorf("provision platform admin tenant %q: %w", id, err)
	}

	if initialAdmin != nil {
		m := *initialAdmin
		m.TenantID = id
		if len(m.Roles) == 0 {
			m.Roles = []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover}
		}
		if _, err := r.UpsertMembership(ctx, m); err != nil {
			return domain.Tenant{}, fmt.Errorf("provision initial platform admin membership: %w", err)
		}
	}
	return r.GetTenant(ctx, id)
}

func boolParam(dialect Dialect, v bool) any {
	if dialect == DialectPostgres {
		return v
	}
	if v {
		return 1
	}
	return 0
}

// GetTenant retrieves a tenant by ID, returning domain.ErrCodeNotFound if missing.
func (r *TenantRepo) GetTenant(ctx context.Context, id domain.TenantID) (domain.Tenant, error) {
	if err := r.checkDB(); err != nil {
		return domain.Tenant{}, err
	}
	cleanID := id.Normalized()
	if err := cleanID.Validate(); err != nil {
		return domain.Tenant{}, err
	}

	var (
		idStr           string
		slug            string
		name            string
		statusStr       string
		isPlatformAdmin bool
		createdEpoch    float64
	)
	err := r.db.QueryRowContext(
		ctx,
		rebind(r.dialect, `SELECT id, slug, name, status, is_platform_admin, created_at FROM tenants WHERE id = ?`),
		string(cleanID),
	).Scan(&idStr, &slug, &name, &statusStr, &isPlatformAdmin, &createdEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Tenant{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("tenant %q not found", cleanID))
	}
	if err != nil {
		return domain.Tenant{}, fmt.Errorf("get tenant %q: %w", cleanID, err)
	}
	return domain.Tenant{
		ID:              domain.TenantID(idStr),
		Slug:            slug,
		Name:            name,
		Status:          domain.TenantStatus(statusStr),
		IsPlatformAdmin: isPlatformAdmin,
		CreatedAt:       epochToTime(createdEpoch),
	}, nil
}

// ListTenants returns all tenants ordered by id ASC.
func (r *TenantRepo) ListTenants(ctx context.Context) ([]domain.Tenant, error) {
	if err := r.checkDB(); err != nil {
		return nil, err
	}
	rows, err := r.db.QueryContext(ctx, `SELECT id, slug, name, status, is_platform_admin, created_at FROM tenants ORDER BY id ASC`)
	if err != nil {
		return nil, fmt.Errorf("list tenants: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := []domain.Tenant{}
	for rows.Next() {
		var (
			idStr           string
			slug            string
			name            string
			statusStr       string
			isPlatformAdmin bool
			createdEpoch    float64
		)
		if err := rows.Scan(&idStr, &slug, &name, &statusStr, &isPlatformAdmin, &createdEpoch); err != nil {
			return nil, fmt.Errorf("scan tenant: %w", err)
		}
		out = append(out, domain.Tenant{
			ID:              domain.TenantID(idStr),
			Slug:            slug,
			Name:            name,
			Status:          domain.TenantStatus(statusStr),
			IsPlatformAdmin: isPlatformAdmin,
			CreatedAt:       epochToTime(createdEpoch),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tenants: %w", err)
	}
	return out, nil
}

// UpsertMembership creates or updates a principal's tenant membership and RBAC
// roles keyed by (issuer, subject, tenant_id).
func (r *TenantRepo) UpsertMembership(ctx context.Context, m domain.TenantMembership) (domain.TenantMembership, error) {
	if err := r.checkDB(); err != nil {
		return domain.TenantMembership{}, err
	}
	issuer := strings.TrimSpace(m.Issuer)
	if issuer == "" {
		return domain.TenantMembership{}, domain.NewError(domain.ErrCodeValidation, "membership issuer is required")
	}
	subject := strings.TrimSpace(m.Subject)
	if subject == "" {
		return domain.TenantMembership{}, domain.NewError(domain.ErrCodeValidation, "membership subject is required")
	}
	tenantID := m.TenantID.Normalized()
	if err := tenantID.Validate(); err != nil {
		return domain.TenantMembership{}, err
	}

	roles := domain.NormalizeRoles(m.Roles)
	now := r.now()
	createdAt := now
	if !m.CreatedAt.IsZero() {
		createdAt = m.CreatedAt.UTC()
	}

	rolesJSON, err := marshalJSONRoleSlice(roles)
	if err != nil {
		return domain.TenantMembership{}, err
	}
	query := rebind(r.dialect, `
		INSERT INTO tenant_memberships (issuer, subject, tenant_id, roles_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (issuer, subject, tenant_id) DO UPDATE SET
			roles_json = EXCLUDED.roles_json,
			updated_at = EXCLUDED.updated_at
	`)
	if _, err := r.db.ExecContext(
		ctx,
		query,
		issuer,
		subject,
		string(tenantID),
		rolesJSON,
		timeToEpoch(createdAt),
		timeToEpoch(now),
	); err != nil {
		return domain.TenantMembership{}, fmt.Errorf("upsert tenant membership (%q, %q, %q): %w", issuer, subject, tenantID, err)
	}
	return r.GetMembership(ctx, issuer, subject, tenantID)
}

// GetMembership retrieves a single (issuer, subject, tenant_id) membership,
// returning domain.ErrCodeNotFound if missing.
func (r *TenantRepo) GetMembership(ctx context.Context, issuer, subject string, tenantID domain.TenantID) (domain.TenantMembership, error) {
	if err := r.checkDB(); err != nil {
		return domain.TenantMembership{}, err
	}
	cleanIssuer := strings.TrimSpace(issuer)
	if cleanIssuer == "" {
		return domain.TenantMembership{}, domain.NewError(domain.ErrCodeValidation, "membership issuer is required")
	}
	cleanSubject := strings.TrimSpace(subject)
	if cleanSubject == "" {
		return domain.TenantMembership{}, domain.NewError(domain.ErrCodeValidation, "membership subject is required")
	}
	cleanTenantID := tenantID.Normalized()
	if err := cleanTenantID.Validate(); err != nil {
		return domain.TenantMembership{}, err
	}

	var (
		iss          string
		sub          string
		tid          string
		rolesRaw     string
		createdEpoch float64
		updatedEpoch float64
	)
	err := r.db.QueryRowContext(
		ctx,
		rebind(r.dialect, `
			SELECT issuer, subject, tenant_id, roles_json, created_at, updated_at
			FROM tenant_memberships
			WHERE issuer = ? AND subject = ? AND tenant_id = ?
		`),
		cleanIssuer, cleanSubject, string(cleanTenantID),
	).Scan(&iss, &sub, &tid, &rolesRaw, &createdEpoch, &updatedEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.TenantMembership{}, domain.NewError(
			domain.ErrCodeNotFound,
			fmt.Sprintf("tenant membership (%q, %q, %q) not found", cleanIssuer, cleanSubject, cleanTenantID),
		)
	}
	if err != nil {
		return domain.TenantMembership{}, fmt.Errorf("get tenant membership (%q, %q, %q): %w", cleanIssuer, cleanSubject, cleanTenantID, err)
	}
	roles, err := unmarshalJSONRoleSlice(rolesRaw)
	if err != nil {
		return domain.TenantMembership{}, fmt.Errorf("decode tenant membership (%q, %q, %q) roles: %w", cleanIssuer, cleanSubject, cleanTenantID, err)
	}
	return domain.TenantMembership{
		Issuer:    iss,
		Subject:   sub,
		TenantID:  domain.TenantID(tid),
		Roles:     roles,
		CreatedAt: epochToTime(createdEpoch),
		UpdatedAt: epochToTime(updatedEpoch),
	}, nil
}

// ListMembershipsForPrincipal returns all memberships for (issuer, subject)
// ordered by tenant_id ASC.
func (r *TenantRepo) ListMembershipsForPrincipal(ctx context.Context, issuer, subject string) ([]domain.TenantMembership, error) {
	if err := r.checkDB(); err != nil {
		return nil, err
	}
	cleanIssuer := strings.TrimSpace(issuer)
	if cleanIssuer == "" {
		return nil, domain.NewError(domain.ErrCodeValidation, "membership issuer is required")
	}
	cleanSubject := strings.TrimSpace(subject)
	if cleanSubject == "" {
		return nil, domain.NewError(domain.ErrCodeValidation, "membership subject is required")
	}

	rows, err := r.db.QueryContext(
		ctx,
		rebind(r.dialect, `
			SELECT issuer, subject, tenant_id, roles_json, created_at, updated_at
			FROM tenant_memberships
			WHERE issuer = ? AND subject = ?
			ORDER BY tenant_id ASC
		`),
		cleanIssuer, cleanSubject,
	)
	if err != nil {
		return nil, fmt.Errorf("list memberships for principal (%q, %q): %w", cleanIssuer, cleanSubject, err)
	}
	defer func() { _ = rows.Close() }()

	return scanMemberships(rows)
}

// ListMembershipsForTenant returns all memberships for tenantID ordered by
// issuer ASC, subject ASC.
func (r *TenantRepo) ListMembershipsForTenant(ctx context.Context, tenantID domain.TenantID) ([]domain.TenantMembership, error) {
	if err := r.checkDB(); err != nil {
		return nil, err
	}
	cleanTenantID := tenantID.Normalized()
	if err := cleanTenantID.Validate(); err != nil {
		return nil, err
	}

	rows, err := r.db.QueryContext(
		ctx,
		rebind(r.dialect, `
			SELECT issuer, subject, tenant_id, roles_json, created_at, updated_at
			FROM tenant_memberships
			WHERE tenant_id = ?
			ORDER BY issuer ASC, subject ASC
		`),
		string(cleanTenantID),
	)
	if err != nil {
		return nil, fmt.Errorf("list memberships for tenant %q: %w", cleanTenantID, err)
	}
	defer func() { _ = rows.Close() }()

	return scanMemberships(rows)
}

// DeleteMembership removes the (issuer, subject, tenant_id) membership row.
func (r *TenantRepo) DeleteMembership(ctx context.Context, issuer, subject string, tenantID domain.TenantID) error {
	if err := r.checkDB(); err != nil {
		return err
	}
	cleanIssuer := strings.TrimSpace(issuer)
	if cleanIssuer == "" {
		return domain.NewError(domain.ErrCodeValidation, "membership issuer is required")
	}
	cleanSubject := strings.TrimSpace(subject)
	if cleanSubject == "" {
		return domain.NewError(domain.ErrCodeValidation, "membership subject is required")
	}
	cleanTenantID := tenantID.Normalized()
	if err := cleanTenantID.Validate(); err != nil {
		return err
	}

	if _, err := r.db.ExecContext(
		ctx,
		rebind(r.dialect, `DELETE FROM tenant_memberships WHERE issuer = ? AND subject = ? AND tenant_id = ?`),
		cleanIssuer, cleanSubject, string(cleanTenantID),
	); err != nil {
		return fmt.Errorf("delete tenant membership (%q, %q, %q): %w", cleanIssuer, cleanSubject, cleanTenantID, err)
	}
	return nil
}

func scanMemberships(rows *sql.Rows) ([]domain.TenantMembership, error) {
	out := []domain.TenantMembership{}
	for rows.Next() {
		var (
			iss          string
			sub          string
			tid          string
			rolesRaw     string
			createdEpoch float64
			updatedEpoch float64
		)
		if err := rows.Scan(&iss, &sub, &tid, &rolesRaw, &createdEpoch, &updatedEpoch); err != nil {
			return nil, fmt.Errorf("scan tenant membership: %w", err)
		}
		roles, err := unmarshalJSONRoleSlice(rolesRaw)
		if err != nil {
			return nil, fmt.Errorf("decode tenant membership roles: %w", err)
		}
		out = append(out, domain.TenantMembership{
			Issuer:    iss,
			Subject:   sub,
			TenantID:  domain.TenantID(tid),
			Roles:     roles,
			CreatedAt: epochToTime(createdEpoch),
			UpdatedAt: epochToTime(updatedEpoch),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tenant memberships: %w", err)
	}
	return out, nil
}
