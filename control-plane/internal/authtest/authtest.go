// Package authtest provides test-only verified domain.Principal constructors
// and context injection helpers. Importing this package from any non-_test.go
// production file is mechanically forbidden via depguard (no-authtest-in-prod)
// and archtest.
package authtest

import (
	"context"
	"fmt"
	"slices"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// NewPrincipal validates and seals claims into a verified domain.Principal for
// tests. Panics immediately if claims are invalid so test setup bugs fail fast.
func NewPrincipal(claims domain.VerifiedPrincipalClaims) domain.Principal {
	if claims.AuthMethod == "" {
		claims.AuthMethod = domain.AuthMethodOIDC
	}
	p, err := domain.NewVerifiedPrincipal(claims)
	if err != nil {
		panic(fmt.Sprintf("authtest.NewPrincipal: %v", err))
	}
	return p
}

// NewOperator constructs a verified operator Principal bound to tenantID.
func NewOperator(tenantID domain.TenantID, username string) domain.Principal {
	return NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantID,
		Issuer:     "https://auth.example.test",
		Subject:    username,
		Username:   username,
		Name:       username,
		UID:        username,
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodOIDC,
	})
}

// NewPlanner constructs a verified planner+operator Principal bound to tenantID.
func NewPlanner(tenantID domain.TenantID, username string) domain.Principal {
	return NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantID,
		Issuer:     "https://auth.example.test",
		Subject:    username,
		Username:   username,
		Name:       username,
		UID:        username,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner},
		AuthMethod: domain.AuthMethodOIDC,
	})
}

// NewApprover constructs a verified approver Principal (without MFA AMR claims)
// bound to tenantID.
func NewApprover(tenantID domain.TenantID, username string) domain.Principal {
	return NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantID,
		Issuer:     "https://auth.example.test",
		Subject:    username,
		Username:   username,
		Name:       username,
		UID:        username,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
		AuthMethod: domain.AuthMethodOIDC,
	})
}

// NewApproverWithMFA constructs a verified approver Principal carrying RFC 8176
// MFA/hardware-key AMR claims bound to tenantID.
func NewApproverWithMFA(tenantID domain.TenantID, username string) domain.Principal {
	return NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantID,
		Issuer:     "https://auth.example.test",
		Subject:    username,
		Username:   username,
		Name:       username,
		UID:        username,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
		AuthMethod: domain.AuthMethodOIDC,
		AMR:        []string{"mfa", "hwk"},
	})
}

// WithRoles returns a verified copy of p with roles replaced. Panics if p is
// not verified.
func WithRoles(p domain.Principal, roles ...domain.Role) domain.Principal {
	if !p.IsVerified() {
		panic("authtest.WithRoles: principal must be verified")
	}
	return NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   p.TenantID,
		Issuer:     p.Issuer,
		Subject:    p.Subject,
		Username:   p.Username,
		Email:      p.Email,
		Name:       p.Name,
		UID:        p.UID,
		OrgID:      p.OrgID,
		Roles:      slices.Clone(roles),
		Groups:     slices.Clone(p.Groups),
		AuthMethod: p.AuthMethod,
		AMR:        slices.Clone(p.AMR),
	})
}

// ContextWithPrincipal attaches a verified domain.Principal to ctx for tests.
// Panics if p is unverified/unauthenticated so tests never silently pass raw
// unsealed struct literals.
func ContextWithPrincipal(ctx context.Context, p domain.Principal) context.Context {
	if !p.IsVerified() || !p.IsAuthenticated() {
		panic("authtest.ContextWithPrincipal: principal must be verified via authtest.NewPrincipal")
	}
	return domain.ContextWithVerifiedPrincipal(ctx, p)
}

// ContextWithTenantID attaches a validated non-empty TenantID to ctx for tests.
// Panics if tenantID is empty or malformed.
func ContextWithTenantID(ctx context.Context, tenantID domain.TenantID) context.Context {
	clean := tenantID.Normalized()
	if err := clean.Validate(); err != nil {
		panic(fmt.Sprintf("authtest.ContextWithTenantID: %v", err))
	}
	return domain.ContextWithTenantID(ctx, clean)
}
