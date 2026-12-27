package domain

import (
	"context"
	"slices"
	"strings"
)

// Role identifies a control-plane RBAC capability granted to a Principal.
type Role string

const (
	RoleOperator Role = "operator"
	RolePlanner  Role = "planner"
	RoleApprover Role = "approver"
)

// IsValidRole reports whether r is one of the canonical control-plane RBAC roles.
func IsValidRole(r Role) bool {
	switch r {
	case RoleOperator, RolePlanner, RoleApprover:
		return true
	default:
		return false
	}
}

// NormalizeRoles lowercases, trims, deduplicates, and filters roles fail-closed
// to only recognized canonical RBAC roles.
func NormalizeRoles(roles []Role) []Role {
	if len(roles) == 0 {
		return nil
	}
	seen := make(map[Role]struct{}, len(roles))
	out := make([]Role, 0, len(roles))
	for _, r := range roles {
		norm := Role(strings.ToLower(strings.TrimSpace(string(r))))
		if !IsValidRole(norm) {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	return out
}

// AuthMethod records how the control plane authenticated a Principal.
type AuthMethod string

const (
	AuthMethodAuthentikProxy AuthMethod = "authentik_proxy"
	AuthMethodOIDC           AuthMethod = "oidc"
	AuthMethodOIDCDevice     AuthMethod = "oidc_device"
	AuthMethodLocalScrypt    AuthMethod = "local_scrypt"
	AuthMethodBearerToken    AuthMethod = "bearer_token"
)

// IsValidAuthMethod reports whether m is a recognized authentication method.
func IsValidAuthMethod(m AuthMethod) bool {
	switch m {
	case AuthMethodAuthentikProxy,
		AuthMethodOIDC,
		AuthMethodOIDCDevice,
		AuthMethodLocalScrypt,
		AuthMethodBearerToken:
		return true
	default:
		return false
	}
}

// VerifiedPrincipalClaims carries the identity attributes verified by an
// authoritative control-plane authenticator (OIDC, trusted forward-auth proxy,
// signed session cookie, static bearer token, or pluggable IdentityProvider)
// before sealing into a verified domain.Principal.
type VerifiedPrincipalClaims struct {
	TenantID   TenantID
	Issuer     string
	Subject    string
	Username   string
	Email      string
	Name       string
	UID        string
	OrgID      string
	Roles      []Role
	Groups     []string
	AuthMethod AuthMethod
	AMR        []string
}

// Principal is the canonical authenticated human or operator identity resolved
// by control-plane authentication. The unexported verified seal ensures raw
// struct literals constructed outside the authentication boundary always fail
// closed (IsVerified() == false, IsAuthenticated() == false).
type Principal struct {
	TenantID   TenantID
	Issuer     string
	Subject    string
	Username   string
	Email      string
	Name       string
	UID        string
	OrgID      string
	Roles      []Role
	Groups     []string
	AuthMethod AuthMethod
	AMR        []string

	verified bool
}

// NewVerifiedPrincipal validates verified authentication claims fail-closed
// and returns a sealed Principal with verified=true. Callers outside the
// authentication boundary cannot forge a verified Principal via a raw struct
// literal.
func NewVerifiedPrincipal(claims VerifiedPrincipalClaims) (Principal, error) {
	if !IsValidAuthMethod(claims.AuthMethod) {
		return Principal{}, NewError(ErrCodeUnauthorized, "unrecognized authentication method")
	}
	username := strings.TrimSpace(claims.Username)
	subject := strings.TrimSpace(claims.Subject)
	uid := strings.TrimSpace(claims.UID)
	if username == "" && subject == "" && uid == "" {
		return Principal{}, NewError(ErrCodeUnauthorized, "principal identity is required")
	}
	p := Principal{
		TenantID:   claims.TenantID.Normalized(),
		Issuer:     strings.TrimSpace(claims.Issuer),
		Subject:    subject,
		Username:   username,
		Email:      strings.TrimSpace(claims.Email),
		Name:       strings.TrimSpace(claims.Name),
		UID:        uid,
		OrgID:      strings.TrimSpace(claims.OrgID),
		Roles:      NormalizeRoles(claims.Roles),
		Groups:     slices.Clone(claims.Groups),
		AuthMethod: claims.AuthMethod,
		AMR:        slices.Clone(claims.AMR),
		verified:   true,
	}
	return p, nil
}

// IsVerified reports whether p was sealed by NewVerifiedPrincipal rather than
// constructed as an unverified raw struct literal.
func (p Principal) IsVerified() bool {
	return p.verified
}

// WithTenantAndRoles returns a copy of an already-verified Principal bound to
// tenantID and (when non-empty) updated tenant-scoped RBAC roles, defensively
// cloning all slice fields. Fails closed if p is unverified or tenantID is
// invalid.
func (p Principal) WithTenantAndRoles(tenantID TenantID, roles []Role) (Principal, error) {
	if !p.verified || !p.IsAuthenticated() {
		return Principal{}, NewError(ErrCodeUnauthorized, "cannot bind tenant to unverified principal")
	}
	cleanTenant := tenantID.Normalized()
	if err := cleanTenant.Validate(); err != nil {
		return Principal{}, err
	}
	out := p
	out.TenantID = cleanTenant
	if len(roles) > 0 {
		out.Roles = NormalizeRoles(roles)
	} else {
		out.Roles = slices.Clone(p.Roles)
	}
	out.Groups = slices.Clone(p.Groups)
	out.AMR = slices.Clone(p.AMR)
	return out, nil
}

// HasTenant reports whether the principal carries a valid non-empty TenantID.
func (p Principal) HasTenant() bool {
	return p.TenantID.Validate() == nil
}

// IsAuthenticated reports whether the principal carries a sealed verified
// identity and recognized authentication method. Fail-closed on unsealed
// struct literals and empty/zero values.
func (p Principal) IsAuthenticated() bool {
	if !p.verified {
		return false
	}
	if !IsValidAuthMethod(p.AuthMethod) {
		return false
	}
	return strings.TrimSpace(p.Username) != "" ||
		strings.TrimSpace(p.Subject) != "" ||
		strings.TrimSpace(p.UID) != ""
}

type (
	verifiedPrincipalContextKey struct{}
	verifiedTenantContextKey    struct{}
)

// ContextWithVerifiedPrincipal attaches a sealed, authenticated Principal to
// ctx. Unverified or unauthenticated principals are rejected fail-closed
// (returning ctx unchanged). Production usage is mechanically restricted by
// archtest to the authentication boundary and test-only authtest helpers.
func ContextWithVerifiedPrincipal(ctx context.Context, p Principal) context.Context {
	if ctx == nil || !p.IsVerified() || !p.IsAuthenticated() {
		return ctx
	}
	return context.WithValue(ctx, verifiedPrincipalContextKey{}, p)
}

// PrincipalFromContext retrieves a sealed, authenticated Principal stored in
// ctx, or (zero, false) fail-closed.
func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	if ctx == nil {
		return Principal{}, false
	}
	p, ok := ctx.Value(verifiedPrincipalContextKey{}).(Principal)
	if !ok || !p.IsVerified() || !p.IsAuthenticated() {
		return Principal{}, false
	}
	return p, true
}

// ContextWithTenantID attaches a validated non-empty TenantID to ctx. Invalid
// or empty TenantIDs are rejected fail-closed (returning ctx unchanged).
func ContextWithTenantID(ctx context.Context, tenantID TenantID) context.Context {
	if ctx == nil {
		return ctx
	}
	clean := tenantID.Normalized()
	if err := clean.Validate(); err != nil {
		return ctx
	}
	return context.WithValue(ctx, verifiedTenantContextKey{}, clean)
}

// TenantIDFromContext retrieves a validated non-empty TenantID stored in ctx,
// or ("", false) fail-closed.
func TenantIDFromContext(ctx context.Context) (TenantID, bool) {
	if ctx == nil {
		return "", false
	}
	tid, ok := ctx.Value(verifiedTenantContextKey{}).(TenantID)
	if !ok {
		return "", false
	}
	clean := tid.Normalized()
	if err := clean.Validate(); err != nil {
		return "", false
	}
	return clean, true
}

// Key returns the stable issuer|subject identity key compatible with workbench
// audit records.
func (p Principal) Key() string {
	iss := strings.TrimSpace(p.Issuer)
	if iss == "" {
		iss = string(p.AuthMethod)
	}
	sub := strings.TrimSpace(p.Subject)
	if sub == "" {
		sub = strings.TrimSpace(p.UID)
	}
	if sub == "" {
		sub = strings.TrimSpace(p.Username)
	}
	if iss == "" && sub == "" {
		return ""
	}
	return iss + "|" + sub
}

// CanonicalID returns the canonical "user:<username>" principal identifier used
// for ACL and audit attribution.
func (p Principal) CanonicalID() string {
	ident := strings.TrimSpace(p.Username)
	if ident == "" {
		ident = strings.TrimSpace(p.Subject)
	}
	if ident == "" {
		ident = strings.TrimSpace(p.UID)
	}
	if ident == "" {
		return ""
	}
	if strings.HasPrefix(ident, "user:") {
		return ident
	}
	return "user:" + ident
}

// DisplayName returns the best human-readable label for the principal.
func (p Principal) DisplayName() string {
	if name := strings.TrimSpace(p.Name); name != "" {
		return name
	}
	if u := strings.TrimSpace(p.Username); u != "" {
		return u
	}
	if s := strings.TrimSpace(p.Subject); s != "" {
		return s
	}
	return strings.TrimSpace(p.UID)
}

// HasRole reports whether the authenticated principal holds the exact role.
// Unauthenticated principals always evaluate to false (fail-closed).
func (p Principal) HasRole(role Role) bool {
	if !p.IsAuthenticated() {
		return false
	}
	target := Role(strings.ToLower(strings.TrimSpace(string(role))))
	if !IsValidRole(target) {
		return false
	}
	for _, r := range p.Roles {
		if Role(strings.ToLower(strings.TrimSpace(string(r)))) == target {
			return true
		}
	}
	return false
}

// CanApprove reports whether the principal is authorized to approve, reject, or
// cancel stories and HITL gates. Strictly requires the approver RBAC role.
func (p Principal) CanApprove() bool {
	return p.HasRole(RoleApprover)
}

// CanPlan reports whether the principal may create or modify work items.
func (p Principal) CanPlan() bool {
	return p.HasRole(RolePlanner) || p.HasRole(RoleApprover)
}

// CanOperate reports whether the principal holds at least operator access.
func (p Principal) CanOperate() bool {
	return p.HasRole(RoleOperator) || p.HasRole(RolePlanner) || p.HasRole(RoleApprover)
}

// HasMFA reports whether the principal's RFC 8176 AMR claims prove multi-factor
// or hardware/WebAuthn step-up authentication.
func (p Principal) HasMFA() bool {
	if !p.IsAuthenticated() || len(p.AMR) == 0 {
		return false
	}
	for _, claim := range p.AMR {
		switch strings.ToLower(strings.TrimSpace(claim)) {
		case "mfa", "hwk", "swk", "otp", "fido", "webauthn", "user":
			return true
		}
	}
	return false
}

// NormalizedAMR returns a trimmed, deduplicated copy of the principal's AMR claims.
func (p Principal) NormalizedAMR() []string {
	if len(p.AMR) == 0 {
		return []string{}
	}
	out := make([]string, 0, len(p.AMR))
	for _, c := range p.AMR {
		clean := strings.ToLower(strings.TrimSpace(c))
		if clean == "" || slices.Contains(out, clean) {
			continue
		}
		out = append(out, clean)
	}
	return out
}
