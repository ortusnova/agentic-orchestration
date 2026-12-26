package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

// SystemStore executes transactions against the global system registry
// (`tenants`, `tenant_memberships`, `control_tokens`). *store.Store satisfies it.
type SystemStore interface {
	System(ctx context.Context, fn func(system.Repos) error) error
}

// TenantService is the transport-agnostic, DI-injectable core domain service
// governing tenant lifecycle, platform-admin bootstrap, and tenant memberships.
// Both api_http controllers and in-process internal/admin commands share it.
type TenantService struct {
	sys                SystemStore
	platformAdminCheck func(domain.Principal) bool
}

// NewTenantService constructs a TenantService backed by sys.
func NewTenantService(sys SystemStore, platformAdminCheck func(domain.Principal) bool) *TenantService {
	return &TenantService{
		sys:                sys,
		platformAdminCheck: platformAdminCheck,
	}
}

// InstallPlatformAdminRequest configures the pre-HTTP superadmin platform
// tenant installation executed by `ao-control install`.
type InstallPlatformAdminRequest struct {
	TenantID     domain.TenantID
	Slug         string
	Name         string
	AdminIssuer  string
	AdminSubject string
	AdminRoles   []domain.Role
}

// InstallPlatformAdminResult reports the provisioned superadmin platform tenant
// and optional initial admin membership.
type InstallPlatformAdminResult struct {
	Tenant     domain.Tenant            `json:"tenant"`
	Membership *domain.TenantMembership `json:"membership,omitempty"`
}

// UpsertTenantRequest updates an existing tenant or (for platform admins)
// provisions a new tenant.
type UpsertTenantRequest struct {
	ID     domain.TenantID
	Slug   string
	Name   string
	Status domain.TenantStatus
}

// TenantOption describes an active tenant accessible to a principal.
type TenantOption struct {
	ID     domain.TenantID     `json:"id"`
	Slug   string              `json:"slug"`
	Name   string              `json:"name"`
	Status domain.TenantStatus `json:"status"`
}

// IsPlatformAdmin reports whether p holds platform-admin authority, either via
// an explicit callback or by being an approver bound to the active immutable
// `is_platform_admin=true` superadmin platform tenant in the database.
func (s *TenantService) IsPlatformAdmin(ctx context.Context, p domain.Principal) bool {
	if s != nil && s.platformAdminCheck != nil && s.platformAdminCheck(p) {
		return true
	}
	if s == nil || s.sys == nil || p.TenantID.IsEmpty() || !p.HasRole(domain.RoleApprover) {
		return false
	}
	var match bool
	_ = s.sys.System(ctx, func(sys system.Repos) error {
		adminTenant, err := sys.Tenants.GetPlatformAdminTenant(ctx)
		if err != nil {
			return err
		}
		match = adminTenant.Status == domain.TenantStatusActive &&
			adminTenant.IsPlatformAdmin &&
			adminTenant.ID.Normalized() == p.TenantID.Normalized()
		return nil
	})
	return match
}

// GetPlatformAdminTenant fetches the sole immutable superadmin platform tenant.
func (s *TenantService) GetPlatformAdminTenant(ctx context.Context) (domain.Tenant, error) {
	if s == nil || s.sys == nil {
		return domain.Tenant{}, domain.NewError(domain.ErrCodeStoreClosed, "tenant store not configured")
	}
	var out domain.Tenant
	if err := s.sys.System(ctx, func(sys system.Repos) error {
		var err error
		out, err = sys.Tenants.GetPlatformAdminTenant(ctx)
		return err
	}); err != nil {
		return domain.Tenant{}, err
	}
	return out, nil
}

// VerifyBootstrapped fails closed if no active immutable `is_platform_admin=true`
// superadmin platform tenant exists in the database.
func (s *TenantService) VerifyBootstrapped(ctx context.Context) (domain.Tenant, error) {
	t, err := s.GetPlatformAdminTenant(ctx)
	if err != nil {
		if domain.IsCode(err, domain.ErrCodeNotFound) {
			return domain.Tenant{}, domain.NewError(
				domain.ErrCodeFailedPrecondition,
				"control plane is not bootstrapped: no superadmin platform tenant exists; run `ao-control install` before starting HTTP",
			)
		}
		return domain.Tenant{}, err
	}
	if !t.IsPlatformAdmin || t.Status != domain.TenantStatusActive {
		return domain.Tenant{}, domain.NewError(
			domain.ErrCodeFailedPrecondition,
			fmt.Sprintf("superadmin platform tenant %q is not active", t.ID),
		)
	}
	return t, nil
}

// InstallPlatformAdminTenant atomically creates the sole immutable
// `is_platform_admin=true` platform tenant and optional initial admin membership.
func (s *TenantService) InstallPlatformAdminTenant(ctx context.Context, req InstallPlatformAdminRequest) (InstallPlatformAdminResult, error) {
	if s == nil || s.sys == nil {
		return InstallPlatformAdminResult{}, domain.NewError(domain.ErrCodeStoreClosed, "tenant store not configured")
	}
	tid := req.TenantID.Normalized()
	if err := tid.Validate(); err != nil {
		return InstallPlatformAdminResult{}, err
	}
	slug := strings.TrimSpace(req.Slug)
	if slug == "" {
		slug = string(tid)
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = slug
	}

	var initialAdmin *domain.TenantMembership
	iss := strings.TrimSpace(req.AdminIssuer)
	sub := strings.TrimSpace(req.AdminSubject)
	if iss != "" || sub != "" {
		if iss == "" || sub == "" {
			return InstallPlatformAdminResult{}, domain.NewError(domain.ErrCodeValidation, "both admin_issuer and admin_subject must be set together")
		}
		roles := domain.NormalizeRoles(req.AdminRoles)
		if len(roles) == 0 {
			roles = []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover}
		}
		initialAdmin = &domain.TenantMembership{
			Issuer:   iss,
			Subject:  sub,
			TenantID: tid,
			Roles:    roles,
		}
	}

	var res InstallPlatformAdminResult
	if err := s.sys.System(ctx, func(sys system.Repos) error {
		saved, err := sys.Tenants.ProvisionPlatformAdminTenant(ctx, domain.Tenant{
			ID:              tid,
			Slug:            slug,
			Name:            name,
			Status:          domain.TenantStatusActive,
			IsPlatformAdmin: true,
		}, initialAdmin)
		if err != nil {
			return err
		}
		res.Tenant = saved
		if initialAdmin != nil {
			m, err := sys.Tenants.GetMembership(ctx, initialAdmin.Issuer, initialAdmin.Subject, tid)
			if err != nil {
				return err
			}
			res.Membership = &m
		}
		return nil
	}); err != nil {
		return InstallPlatformAdminResult{}, err
	}
	return res, nil
}

// AccessibleTenants returns the deduplicated active tenants accessible to p.
func (s *TenantService) AccessibleTenants(ctx context.Context, p domain.Principal) []TenantOption {
	seen := make(map[domain.TenantID]struct{})
	out := make([]TenantOption, 0)
	add := func(opt TenantOption) {
		tid := opt.ID.Normalized()
		if tid.IsEmpty() {
			return
		}
		if _, dup := seen[tid]; dup {
			return
		}
		seen[tid] = struct{}{}
		opt.ID = tid
		if opt.Name == "" {
			opt.Name = string(tid)
		}
		if opt.Slug == "" {
			opt.Slug = string(tid)
		}
		out = append(out, opt)
	}

	if s != nil && s.sys != nil {
		_ = s.sys.System(ctx, func(sys system.Repos) error {
			if strings.TrimSpace(p.Issuer) != "" && strings.TrimSpace(p.Subject) != "" {
				memberships, err := sys.Tenants.ListMembershipsForPrincipal(ctx, p.Issuer, p.Subject)
				if err == nil {
					for _, m := range memberships {
						t, getErr := sys.Tenants.GetTenant(ctx, m.TenantID)
						if getErr != nil || t.Status != domain.TenantStatusActive {
							continue
						}
						add(TenantOption{ID: t.ID, Slug: t.Slug, Name: t.Name, Status: t.Status})
					}
				}
			}
			if !p.TenantID.IsEmpty() {
				if t, err := sys.Tenants.GetTenant(ctx, p.TenantID); err == nil && t.Status == domain.TenantStatusActive {
					add(TenantOption{ID: t.ID, Slug: t.Slug, Name: t.Name, Status: t.Status})
				}
			}
			return nil
		})
	}
	if !p.TenantID.IsEmpty() {
		add(TenantOption{ID: p.TenantID, Slug: string(p.TenantID), Name: string(p.TenantID), Status: domain.TenantStatusActive})
	}
	return out
}

// UpsertTenant creates or updates a tenant while enforcing fail-closed
// platform-admin authority for creating new tenants, modifying other tenants,
// or changing tenant status.
func (s *TenantService) UpsertTenant(ctx context.Context, actor domain.Principal, req UpsertTenantRequest) (domain.Tenant, error) {
	if s == nil || s.sys == nil {
		return domain.Tenant{}, domain.NewError(domain.ErrCodeStoreClosed, "tenant store not configured")
	}
	tid := req.ID.Normalized()
	if err := tid.Validate(); err != nil {
		return domain.Tenant{}, err
	}

	platformAdmin := s.IsPlatformAdmin(ctx, actor)
	if !platformAdmin && actor.TenantID.Normalized() != tid {
		return domain.Tenant{}, domain.NewError(
			domain.ErrCodeForbidden,
			"tenant approver cannot create, modify, or suspend another tenant; platform admin is required",
		)
	}

	slug := strings.TrimSpace(req.Slug)
	if slug == "" {
		slug = string(tid)
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = slug
	}
	status := req.Status
	if status == "" {
		status = domain.TenantStatusActive
	}

	var saved domain.Tenant
	if err := s.sys.System(ctx, func(sys system.Repos) error {
		if !platformAdmin {
			existing, getErr := sys.Tenants.GetTenant(ctx, tid)
			if getErr != nil {
				return domain.NewError(domain.ErrCodeForbidden, "only platform admins may provision new tenants")
			}
			if req.Status != "" && req.Status != existing.Status {
				return domain.NewError(domain.ErrCodeForbidden, "only platform admins may change tenant status")
			}
			status = existing.Status
		}
		var txErr error
		saved, txErr = sys.Tenants.UpsertTenant(ctx, domain.Tenant{
			ID:     tid,
			Slug:   slug,
			Name:   name,
			Status: status,
		})
		return txErr
	}); err != nil {
		return domain.Tenant{}, err
	}
	return saved, nil
}

func (s *TenantService) authorizeTenantAdminScope(ctx context.Context, actor domain.Principal, target domain.TenantID) (domain.TenantID, error) {
	clean := target.Normalized()
	if err := clean.Validate(); err != nil {
		return "", err
	}
	if !s.IsPlatformAdmin(ctx, actor) && actor.TenantID.Normalized() != clean {
		return "", domain.NewError(domain.ErrCodeForbidden, "approver can only manage memberships for their active verified tenant")
	}
	return clean, nil
}

// ListMemberships returns all memberships for target after checking tenant scope.
func (s *TenantService) ListMemberships(ctx context.Context, actor domain.Principal, target domain.TenantID) ([]domain.TenantMembership, error) {
	if s == nil || s.sys == nil {
		return nil, domain.NewError(domain.ErrCodeStoreClosed, "tenant store not configured")
	}
	clean, err := s.authorizeTenantAdminScope(ctx, actor, target)
	if err != nil {
		return nil, err
	}
	var items []domain.TenantMembership
	if err := s.sys.System(ctx, func(sys system.Repos) error {
		var txErr error
		items, txErr = sys.Tenants.ListMembershipsForTenant(ctx, clean)
		return txErr
	}); err != nil {
		return nil, err
	}
	if items == nil {
		items = []domain.TenantMembership{}
	}
	return items, nil
}

// UpsertMembership creates or updates a principal membership in target.
func (s *TenantService) UpsertMembership(ctx context.Context, actor domain.Principal, target domain.TenantID, m domain.TenantMembership) (domain.TenantMembership, error) {
	if s == nil || s.sys == nil {
		return domain.TenantMembership{}, domain.NewError(domain.ErrCodeStoreClosed, "tenant store not configured")
	}
	clean, err := s.authorizeTenantAdminScope(ctx, actor, target)
	if err != nil {
		return domain.TenantMembership{}, err
	}
	m.TenantID = clean
	m.Issuer = strings.TrimSpace(m.Issuer)
	m.Subject = strings.TrimSpace(m.Subject)

	var saved domain.TenantMembership
	if err := s.sys.System(ctx, func(sys system.Repos) error {
		var txErr error
		saved, txErr = sys.Tenants.UpsertMembership(ctx, m)
		return txErr
	}); err != nil {
		return domain.TenantMembership{}, err
	}
	return saved, nil
}

// DeleteMembership deletes a principal membership from target.
func (s *TenantService) DeleteMembership(ctx context.Context, actor domain.Principal, target domain.TenantID, issuer, subject string) error {
	if s == nil || s.sys == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "tenant store not configured")
	}
	clean, err := s.authorizeTenantAdminScope(ctx, actor, target)
	if err != nil {
		return err
	}
	iss := strings.TrimSpace(issuer)
	sub := strings.TrimSpace(subject)
	if iss == "" || sub == "" {
		return domain.NewError(domain.ErrCodeValidation, "issuer and subject are required")
	}
	return s.sys.System(ctx, func(sys system.Repos) error {
		return sys.Tenants.DeleteMembership(ctx, iss, sub, clean)
	})
}
