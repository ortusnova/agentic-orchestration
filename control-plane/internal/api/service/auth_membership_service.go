package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

// TenantResolutionError reports a fail-closed failure while resolving a
// principal's verified tenant context and active membership. Unauthorized
// distinguishes 401-class failures (unverified identity, missing store, or
// revoked cookie membership) from 403-class authorization failures.
type TenantResolutionError struct {
	Code         string
	Message      string
	Unauthorized bool
}

// Error implements error.
func (e *TenantResolutionError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// TenantResolutionDecision carries the verified target TenantID and optional
// membership-derived RBAC roles computed by AuthMembershipService. The HTTP
// authentication boundary binds these onto the sealed domain.Principal via
// Principal.WithTenantAndRoles.
type TenantResolutionDecision struct {
	TenantID domain.TenantID
	Roles    []domain.Role
}

// ResolveTenantContextRequest holds inputs for fail-closed tenant context
// resolution on an authenticated principal.
type ResolveTenantContextRequest struct {
	Principal       domain.Principal
	ViaCookie       bool
	RequestedTenant string
}

// AuthMembershipService is the transport-agnostic, DI-injectable core domain
// service governing tenant membership lookup/verification, active tenant
// enumeration, fail-closed tenant-context resolution, and platform-admin
// resolution against SystemStore.
type AuthMembershipService struct {
	sys SystemStore
}

// NewAuthMembershipService constructs an AuthMembershipService backed by sys.
// A nil sys is allowed for deployments without a membership store; membership
// queries fail closed and ResolveTenantContext relies strictly on verified
// credential claims where permitted.
func NewAuthMembershipService(sys SystemStore) *AuthMembershipService {
	return &AuthMembershipService{sys: sys}
}

// Configured reports whether the service has a non-nil SystemStore.
func (s *AuthMembershipService) Configured() bool {
	return s != nil && s.sys != nil
}

// LookupActiveMembership looks up (issuer, subject, tenantID) and verifies that
// the target tenant exists and is active. Returns (zero, false, nil) when no
// active membership exists.
func (s *AuthMembershipService) LookupActiveMembership(
	ctx context.Context,
	issuer, subject string,
	tenantID domain.TenantID,
) (domain.TenantMembership, bool, error) {
	if !s.Configured() {
		return domain.TenantMembership{}, false, domain.NewError(domain.ErrCodeStoreClosed, "tenant membership store is not configured")
	}
	cleanTenant := tenantID.Normalized()
	if err := cleanTenant.Validate(); err != nil {
		return domain.TenantMembership{}, false, err
	}
	var (
		membership domain.TenantMembership
		found      bool
	)
	err := s.sys.System(ctx, func(sys system.Repos) error {
		m, err := sys.Tenants.GetMembership(ctx, issuer, subject, cleanTenant)
		if err != nil {
			if domain.IsCode(err, domain.ErrCodeNotFound) {
				return nil
			}
			return err
		}
		t, err := sys.Tenants.GetTenant(ctx, cleanTenant)
		if err != nil {
			if domain.IsCode(err, domain.ErrCodeNotFound) {
				return nil
			}
			return err
		}
		if t.Status != domain.TenantStatusActive {
			return nil
		}
		membership = m
		found = true
		return nil
	})
	return membership, found, err
}

// ListActiveMemberships returns all memberships for (issuer, subject) whose
// target tenant exists and has status active.
func (s *AuthMembershipService) ListActiveMemberships(
	ctx context.Context,
	issuer, subject string,
) ([]domain.TenantMembership, error) {
	if !s.Configured() {
		return nil, domain.NewError(domain.ErrCodeStoreClosed, "tenant membership store is not configured")
	}
	var out []domain.TenantMembership
	err := s.sys.System(ctx, func(sys system.Repos) error {
		all, err := sys.Tenants.ListMembershipsForPrincipal(ctx, issuer, subject)
		if err != nil {
			return err
		}
		for _, m := range all {
			t, err := sys.Tenants.GetTenant(ctx, m.TenantID)
			if err != nil {
				if domain.IsCode(err, domain.ErrCodeNotFound) {
					continue
				}
				return err
			}
			if t.Status == domain.TenantStatusActive {
				out = append(out, m)
			}
		}
		return nil
	})
	return out, err
}

// CheckClaimTenantWithoutMembership reports whether (issuer, subject) holds any
// tenant_memberships rows at all and whether claimTenant exists with status
// active. Used when verifying IdP/proxy tenant claims for principals not yet
// managed via explicit membership rows.
func (s *AuthMembershipService) CheckClaimTenantWithoutMembership(
	ctx context.Context,
	issuer, subject string,
	claimTenant domain.TenantID,
) (hasAnyMembership bool, tenantActive bool, err error) {
	if !s.Configured() {
		return false, false, domain.NewError(domain.ErrCodeStoreClosed, "tenant membership store is not configured")
	}
	cleanTenant := claimTenant.Normalized()
	if err := cleanTenant.Validate(); err != nil {
		return false, false, err
	}
	err = s.sys.System(ctx, func(sys system.Repos) error {
		all, listErr := sys.Tenants.ListMembershipsForPrincipal(ctx, issuer, subject)
		if listErr != nil {
			return listErr
		}
		hasAnyMembership = len(all) > 0
		t, getErr := sys.Tenants.GetTenant(ctx, cleanTenant)
		if getErr != nil {
			if domain.IsCode(getErr, domain.ErrCodeNotFound) {
				tenantActive = false
				return nil
			}
			return getErr
		}
		tenantActive = t.Status == domain.TenantStatusActive
		return nil
	})
	return hasAnyMembership, tenantActive, err
}

// ListActiveTenantIDs returns the IDs of all active tenants in the global
// system registry.
func (s *AuthMembershipService) ListActiveTenantIDs(ctx context.Context) ([]domain.TenantID, error) {
	if !s.Configured() {
		return nil, domain.NewError(domain.ErrCodeStoreClosed, "tenant membership store is not configured")
	}
	var ids []domain.TenantID
	err := s.sys.System(ctx, func(sys system.Repos) error {
		tenants, listErr := sys.Tenants.ListTenants(ctx)
		if listErr != nil {
			return listErr
		}
		for _, t := range tenants {
			if t.Status == domain.TenantStatusActive {
				ids = append(ids, t.ID)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ids, nil
}

// IsPlatformAdmin reports whether p is a verified, authenticated approver bound
// to the sole active immutable `is_platform_admin=true` superadmin platform
// tenant in SystemStore. Fails closed on errors or missing configuration.
func (s *AuthMembershipService) IsPlatformAdmin(ctx context.Context, p domain.Principal) bool {
	if !s.Configured() || !p.IsVerified() || !p.IsAuthenticated() || p.TenantID.IsEmpty() || !p.HasRole(domain.RoleApprover) {
		return false
	}
	var match bool
	if err := s.sys.System(ctx, func(sys system.Repos) error {
		adminTenant, err := sys.Tenants.GetPlatformAdminTenant(ctx)
		if err != nil {
			return err
		}
		match = adminTenant.Status == domain.TenantStatusActive &&
			adminTenant.IsPlatformAdmin &&
			adminTenant.ID.Normalized() == p.TenantID.Normalized()
		return nil
	}); err != nil {
		return false
	}
	return match
}

// ResolveTenantContext resolves and verifies a principal's target TenantID and
// membership-derived roles exclusively from verified credentials, trusted proxy
// claims, or active tenant_memberships. Empty/invalid tenants or revoked
// memberships fail closed with *TenantResolutionError and unverified selectors
// can never switch tenants.
func (s *AuthMembershipService) ResolveTenantContext(
	ctx context.Context,
	req ResolveTenantContextRequest,
) (TenantResolutionDecision, error) {
	p := req.Principal
	if !p.IsVerified() || !p.IsAuthenticated() {
		return TenantResolutionDecision{}, &TenantResolutionError{
			Code:         "unauthorized",
			Message:      "unverified principal",
			Unauthorized: true,
		}
	}
	decide := func(tid domain.TenantID, roles []domain.Role) (TenantResolutionDecision, error) {
		clean := tid.Normalized()
		if err := clean.Validate(); err != nil {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:    "invalid_tenant",
				Message: "invalid tenant identifier",
			}
		}
		return TenantResolutionDecision{
			TenantID: clean,
			Roles:    roles,
		}, nil
	}

	claimTenant := p.TenantID.Normalized()
	if !claimTenant.IsEmpty() {
		if err := claimTenant.Validate(); err != nil {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:    "invalid_tenant",
				Message: "invalid tenant identifier",
			}
		}
	}

	var requested domain.TenantID
	if rawRequested := strings.TrimSpace(req.RequestedTenant); rawRequested != "" {
		requested = domain.TenantID(rawRequested).Normalized()
		if err := requested.Validate(); err != nil {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:    "invalid_tenant",
				Message: "invalid requested tenant_id",
			}
		}
	}

	// Cookie-authenticated requests (except local_scrypt) MUST re-verify
	// (Issuer, Subject, TenantID) and roles against tenant_memberships on every
	// request so revoked memberships take effect immediately.
	if req.ViaCookie && p.AuthMethod != domain.AuthMethodLocalScrypt {
		if !s.Configured() {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:         "tenant_store_unavailable",
				Message:      "tenant membership store is not configured",
				Unauthorized: true,
			}
		}
		targetTenant := claimTenant
		if !requested.IsEmpty() {
			targetTenant = requested
		}
		if targetTenant.IsEmpty() {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:    "tenant_required",
				Message: "tenant context is required",
			}
		}
		membership, ok, err := s.LookupActiveMembership(ctx, p.Issuer, p.Subject, targetTenant)
		if err != nil {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:         "membership_check_failed",
				Message:      "failed to verify tenant membership",
				Unauthorized: true,
			}
		}
		if !ok {
			if !requested.IsEmpty() && requested != claimTenant {
				return TenantResolutionDecision{}, &TenantResolutionError{
					Code:    "tenant_forbidden",
					Message: "principal does not have access to requested tenant",
				}
			}
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:         "membership_revoked",
				Message:      "tenant membership revoked or missing",
				Unauthorized: true,
			}
		}
		return decide(membership.TenantID, membership.Roles)
	}

	// Static bearer tokens and local_scrypt are pinned strictly to their
	// configured TenantID and cannot switch tenants via request parameters.
	if p.AuthMethod == domain.AuthMethodBearerToken || p.AuthMethod == domain.AuthMethodLocalScrypt {
		if claimTenant.IsEmpty() {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:    "tenant_required",
				Message: "tenant context is required",
			}
		}
		if !requested.IsEmpty() && requested != claimTenant {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:    "tenant_forbidden",
				Message: "cannot switch tenant on static credential",
			}
		}
		return decide(claimTenant, nil)
	}

	// Non-cookie OIDC / Authentik proxy requests in always-multi-tenant mode.
	if s.Configured() && strings.TrimSpace(p.Issuer) != "" && strings.TrimSpace(p.Subject) != "" {
		if !requested.IsEmpty() {
			membership, ok, err := s.LookupActiveMembership(ctx, p.Issuer, p.Subject, requested)
			if err != nil {
				return TenantResolutionDecision{}, &TenantResolutionError{
					Code:    "membership_check_failed",
					Message: "failed to verify tenant membership",
				}
			}
			if ok {
				return decide(membership.TenantID, membership.Roles)
			}
			if !claimTenant.IsEmpty() && requested == claimTenant {
				hasAny, activeOK, err := s.CheckClaimTenantWithoutMembership(ctx, p.Issuer, p.Subject, claimTenant)
				if err != nil {
					return TenantResolutionDecision{}, &TenantResolutionError{
						Code:    "membership_check_failed",
						Message: "failed to verify tenant context",
					}
				}
				if !hasAny && activeOK {
					return decide(claimTenant, nil)
				}
			}
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:    "tenant_forbidden",
				Message: "principal does not have access to requested tenant",
			}
		}

		if !claimTenant.IsEmpty() {
			membership, ok, err := s.LookupActiveMembership(ctx, p.Issuer, p.Subject, claimTenant)
			if err != nil {
				return TenantResolutionDecision{}, &TenantResolutionError{
					Code:    "membership_check_failed",
					Message: "failed to verify tenant membership",
				}
			}
			if ok {
				return decide(membership.TenantID, membership.Roles)
			}
			hasAny, activeOK, err := s.CheckClaimTenantWithoutMembership(ctx, p.Issuer, p.Subject, claimTenant)
			if err != nil {
				return TenantResolutionDecision{}, &TenantResolutionError{
					Code:    "membership_check_failed",
					Message: "failed to verify tenant context",
				}
			}
			if hasAny || !activeOK {
				return TenantResolutionDecision{}, &TenantResolutionError{
					Code:    "tenant_forbidden",
					Message: "principal does not have active membership in claimed tenant",
				}
			}
			return decide(claimTenant, nil)
		}

		// No explicit tenant claim: resolve from tenant_memberships (only if unambiguous).
		activeMemberships, err := s.ListActiveMemberships(ctx, p.Issuer, p.Subject)
		if err != nil {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:    "membership_check_failed",
				Message: "failed to resolve tenant memberships",
			}
		}
		if len(activeMemberships) == 0 {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:    "tenant_required",
				Message: "tenant context is required",
			}
		}
		if len(activeMemberships) > 1 {
			return TenantResolutionDecision{}, &TenantResolutionError{
				Code:    "tenant_ambiguous",
				Message: "multiple tenant memberships exist; select a tenant",
			}
		}
		return decide(activeMemberships[0].TenantID, activeMemberships[0].Roles)
	}

	// Without SystemStore: rely strictly on verified IdP/proxy claim.
	if claimTenant.IsEmpty() {
		return TenantResolutionDecision{}, &TenantResolutionError{
			Code:    "tenant_required",
			Message: "tenant context is required",
		}
	}
	if !requested.IsEmpty() && requested != claimTenant {
		return TenantResolutionDecision{}, &TenantResolutionError{
			Code:    "tenant_forbidden",
			Message: "principal does not have access to requested tenant",
		}
	}
	return decide(claimTenant, nil)
}
