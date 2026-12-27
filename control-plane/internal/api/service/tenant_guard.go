package service

import "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"

// requirePrincipalInTenant enforces fail-closed verified principal-to-tenant
// binding for DI-injectable domain service mutation and custody methods.
func requirePrincipalInTenant(tid domain.TenantID, principal domain.Principal) (domain.TenantID, error) {
	if !principal.IsVerified() || !principal.IsAuthenticated() {
		return "", domain.NewError(domain.ErrCodeUnauthorized, "verified authenticated principal is required")
	}
	clean := tid.Normalized()
	if err := clean.Validate(); err != nil {
		return "", err
	}
	if principal.TenantID.Normalized() != clean {
		return "", domain.NewError(domain.ErrCodeForbidden, "principal tenant does not match target tenant")
	}
	return clean, nil
}
