package domain

import (
	"fmt"
	"strings"
	"time"
)

// TenantID uniquely identifies an isolated company/organization account.
// It is the root isolation key across tenant-scoped ledger tables and
// PostgreSQL FORCE ROW LEVEL SECURITY policies.
type TenantID string

// Normalized returns the trimmed string value of id.
func (id TenantID) Normalized() TenantID {
	return TenantID(strings.TrimSpace(string(id)))
}

// IsEmpty reports whether id is blank after trimming whitespace.
func (id TenantID) IsEmpty() bool {
	return id.Normalized() == ""
}

// String returns the raw string form of id.
func (id TenantID) String() string {
	return string(id)
}

// Validate enforces a non-empty, well-formed TenantID fail-closed.
func (id TenantID) Validate() error {
	clean := id.Normalized()
	if clean == "" {
		return NewError(ErrCodeValidation, "tenant_id is required")
	}
	if len(clean) > 128 {
		return NewError(ErrCodeValidation, "tenant_id exceeds maximum length of 128 characters")
	}
	for _, r := range clean {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return NewError(ErrCodeValidation, fmt.Sprintf("tenant_id %q contains invalid character %q", clean, r))
	}
	return nil
}

// TenantStatus tracks the lifecycle state of a company tenant account.
type TenantStatus string

const (
	TenantStatusActive    TenantStatus = "active"
	TenantStatusSuspended TenantStatus = "suspended"
)

// IsValidTenantStatus reports whether s is a recognized TenantStatus.
func IsValidTenantStatus(s TenantStatus) bool {
	return s == TenantStatusActive || s == TenantStatusSuspended
}

// Tenant is an isolated company/organization account stored in the global
// system registry (`tenants`). Exactly one immutable tenant may hold
// IsPlatformAdmin=true (provisioned pre-HTTP via `ao-control install`).
type Tenant struct {
	ID              TenantID     `json:"id"`
	Slug            string       `json:"slug"`
	Name            string       `json:"name"`
	Status          TenantStatus `json:"status"`
	IsPlatformAdmin bool         `json:"is_platform_admin"`
	CreatedAt       time.Time    `json:"created_at"`
}

// Validate enforces fail-closed invariants on a Tenant record.
func (t Tenant) Validate() error {
	if err := t.ID.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(t.Slug) == "" {
		return NewError(ErrCodeValidation, "tenant slug is required")
	}
	if strings.TrimSpace(t.Name) == "" {
		return NewError(ErrCodeValidation, "tenant name is required")
	}
	if t.Status != "" && !IsValidTenantStatus(t.Status) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid tenant status %q", t.Status))
	}
	return nil
}

// TenantMembership maps a verified IdP `(Issuer, Subject)` identity to a
// specific Tenant and its tenant-scoped RBAC roles.
type TenantMembership struct {
	Issuer    string    `json:"issuer"`
	Subject   string    `json:"subject"`
	TenantID  TenantID  `json:"tenant_id"`
	Roles     []Role    `json:"roles"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Validate enforces fail-closed invariants on a TenantMembership record.
func (m TenantMembership) Validate() error {
	if strings.TrimSpace(m.Issuer) == "" {
		return NewError(ErrCodeValidation, "membership issuer is required")
	}
	if strings.TrimSpace(m.Subject) == "" {
		return NewError(ErrCodeValidation, "membership subject is required")
	}
	if err := m.TenantID.Validate(); err != nil {
		return err
	}
	for _, r := range m.Roles {
		if !IsValidRole(r) {
			return NewError(ErrCodeValidation, fmt.Sprintf("invalid membership role %q", r))
		}
	}
	return nil
}
