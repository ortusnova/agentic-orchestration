package acpgateway

import (
	"cmp"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// ProviderScope declares whether a provider uses org-shared credentials
// ("org") or per-user personal subscriptions ("personal").
type ProviderScope string

const (
	// ScopeOrg denotes an organization-entitled provider (optionally gated by
	// AllowedGroups) whose credentials belong to the organization, not a user.
	ScopeOrg ProviderScope = "org"

	// ScopePersonal denotes a personal per-user subscription provider backed by
	// OpenBao users/<uid>/<provider> custody with hard cross-user isolation.
	ScopePersonal ProviderScope = "personal"
)

// SessionMode tags whether a session is interactive or autonomous for policy
// and OpenObserve telemetry attribution.
const (
	SessionModeInteractive = "interactive"
	SessionModeAutonomous  = "autonomous"
)

// Typed authorization errors for cross-user isolation, delegation, and group
// entitlements.
var (
	ErrCrossUserAccess   = errors.New("acp-gateway authz: cross-user credential access denied")
	ErrDelegationDenied  = errors.New("acp-gateway authz: autonomous delegation denied")
	ErrGroupNotEntitled  = errors.New("acp-gateway authz: principal lacks required group entitlement")
	ErrPrincipalRequired = errors.New("acp-gateway authz: authenticated principal required")
)

var (
	userSegmentRe       = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	credentialSegmentRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	principalRe         = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:@/-]{0,127}$`)
	groupNameRe         = regexp.MustCompile(`^[a-z0-9][a-z0-9._:/-]{0,63}$`)
	tenantIDRe          = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
)

// PrincipalContext carries the verified caller identity, tenant binding, group
// memberships, optional autonomous delegation principal, and session mode.
type PrincipalContext struct {
	TenantID       string `json:"tenant_id,omitempty"`
	Principal      string
	DelegatedBy    string
	Groups         []string
	SessionMode    string
	RequestedOwner string
	SessionToken   secret.Secret
}

// ParseUserPrincipal extracts the safe UID from a canonical "user:<uid>"
// principal string. Returns ("", false) for non-user or malformed values.
func ParseUserPrincipal(principal string) (string, bool) {
	p := strings.TrimSpace(principal)
	if !strings.HasPrefix(p, "user:") {
		return "", false
	}
	uid := strings.TrimPrefix(p, "user:")
	if !validUserSegment(uid) {
		return "", false
	}
	return uid, true
}

func validUserSegment(seg string) bool {
	if seg == "" || strings.Contains(seg, "..") || strings.ContainsAny(seg, `/\`) {
		return false
	}
	return userSegmentRe.MatchString(seg)
}

func validCredentialSegment(seg string) bool {
	if seg == "" || strings.Contains(seg, "..") || strings.ContainsAny(seg, `/\`) {
		return false
	}
	return credentialSegmentRe.MatchString(seg)
}

// Validate checks that all non-empty principal, delegation, and group fields
// are syntactically valid and free of cross-user impersonation attempts.
func (p PrincipalContext) Validate() error {
	if p.TenantID != "" {
		if strings.Contains(p.TenantID, "..") || !tenantIDRe.MatchString(p.TenantID) {
			return fmt.Errorf("%w: invalid tenant_id %q", ErrPrincipalRequired, p.TenantID)
		}
	}
	if p.Principal != "" {
		if strings.Contains(p.Principal, "..") || !principalRe.MatchString(p.Principal) {
			return fmt.Errorf("%w: invalid principal %q", ErrPrincipalRequired, p.Principal)
		}
		if strings.HasPrefix(p.Principal, "user:") {
			if _, ok := ParseUserPrincipal(p.Principal); !ok {
				return fmt.Errorf("%w: invalid user principal %q", ErrPrincipalRequired, p.Principal)
			}
		}
	}
	if p.DelegatedBy != "" {
		if _, ok := ParseUserPrincipal(p.DelegatedBy); !ok {
			return fmt.Errorf("%w: delegated_by must be canonical user:<uid>, got %q", ErrDelegationDenied, p.DelegatedBy)
		}
	}
	if p.RequestedOwner != "" {
		owner := p.RequestedOwner
		if strings.HasPrefix(owner, "user:") {
			if _, ok := ParseUserPrincipal(owner); !ok {
				return fmt.Errorf("%w: invalid credential owner %q", ErrCrossUserAccess, owner)
			}
		} else if !validUserSegment(owner) {
			return fmt.Errorf("%w: invalid credential owner %q", ErrCrossUserAccess, owner)
		}
	}
	for _, g := range p.Groups {
		if !groupNameRe.MatchString(g) {
			return fmt.Errorf("%w: invalid group name %q", ErrGroupNotEntitled, g)
		}
	}
	if p.SessionMode != "" && p.SessionMode != SessionModeInteractive && p.SessionMode != SessionModeAutonomous {
		return fmt.Errorf("invalid session_mode %q: want %q or %q", p.SessionMode, SessionModeInteractive, SessionModeAutonomous)
	}
	// Hard cross-user isolation: a human user principal can never claim
	// delegated_by for another human user, and a delegated autonomous run can
	// never target a different user's credentials.
	if uid, ok := ParseUserPrincipal(p.Principal); ok {
		if p.DelegatedBy != "" {
			delUID, _ := ParseUserPrincipal(p.DelegatedBy)
			if delUID != uid {
				return fmt.Errorf("%w: user %q cannot delegate as %q", ErrCrossUserAccess, p.Principal, p.DelegatedBy)
			}
		}
		if ownerUID := p.RequestedOwnerUID(); ownerUID != "" && ownerUID != uid {
			return fmt.Errorf("%w: user %q cannot access credentials owned by user:%s", ErrCrossUserAccess, p.Principal, ownerUID)
		}
	} else if delUID, ok := ParseUserPrincipal(p.DelegatedBy); ok {
		if ownerUID := p.RequestedOwnerUID(); ownerUID != "" && ownerUID != delUID {
			return fmt.Errorf("%w: delegated_by %q cannot access credentials owned by user:%s", ErrCrossUserAccess, p.DelegatedBy, ownerUID)
		}
	}
	return nil
}

// IsUser reports whether Principal is a canonical human "user:<uid>".
func (p PrincipalContext) IsUser() bool {
	_, ok := ParseUserPrincipal(p.Principal)
	return ok
}

// UserID returns the human UID when Principal is "user:<uid>".
func (p PrincipalContext) UserID() string {
	uid, _ := ParseUserPrincipal(p.Principal)
	return uid
}

// DelegatedByUID returns the human UID from DelegatedBy ("user:<uid>").
func (p PrincipalContext) DelegatedByUID() string {
	uid, _ := ParseUserPrincipal(p.DelegatedBy)
	return uid
}

// RequestedOwnerUID normalizes RequestedOwner (accepting "alice" or
// "user:alice") into a bare UID.
func (p PrincipalContext) RequestedOwnerUID() string {
	raw := strings.TrimSpace(p.RequestedOwner)
	if raw == "" {
		return ""
	}
	if uid, ok := ParseUserPrincipal(raw); ok {
		return uid
	}
	if validUserSegment(raw) {
		return raw
	}
	return ""
}

// EffectiveSessionMode returns interactive for human user principals (unless
// explicitly overridden) and autonomous otherwise.
func (p PrincipalContext) EffectiveSessionMode() string {
	if p.SessionMode != "" {
		return p.SessionMode
	}
	if p.IsUser() {
		return SessionModeInteractive
	}
	return SessionModeAutonomous
}

// HasAnyGroup reports whether the principal belongs to at least one group in
// required.
func (p PrincipalContext) HasAnyGroup(required []string) bool {
	if len(required) == 0 {
		return true
	}
	for _, want := range required {
		if slices.Contains(p.Groups, want) {
			return true
		}
	}
	return false
}

// DelegationOptIn records whether a user's personal subscription in OpenBao
// has explicitly opted in to autonomous delegation.
type DelegationOptIn struct {
	AllowDelegation   bool
	AllowedPrincipals []string
}

// Permits reports whether opt-in allows principal to execute autonomously
// under delegation.
func (d *DelegationOptIn) Permits(principal string) bool {
	if d == nil || !d.AllowDelegation {
		return false
	}
	if len(d.AllowedPrincipals) == 0 {
		return true
	}
	for _, allowed := range d.AllowedPrincipals {
		if allowed == "*" || allowed == principal {
			return true
		}
	}
	return false
}

// CredentialAccess describes the authorized credential binding for one session
// or catalog probe.
type CredentialAccess struct {
	Scope              ProviderScope
	CredentialOwnerUID string
	Delegated          bool
}

// AuthorizeProviderAccess enforces hard cross-user credential isolation,
// group-entitled org provider access, and explicit delegated_by opt-in for
// autonomous runs.
func AuthorizeProviderAccess(pc PrincipalContext, agent AgentConfig, optIn *DelegationOptIn) (CredentialAccess, error) {
	if err := pc.Validate(); err != nil {
		return CredentialAccess{}, err
	}
	scope := agent.EffectiveScope()
	if scope == ScopeOrg {
		if !pc.HasAnyGroup(agent.AllowedGroups) {
			return CredentialAccess{}, fmt.Errorf("%w: provider %q requires one of groups [%s]",
				ErrGroupNotEntitled, agent.EffectiveProvider(), strings.Join(agent.AllowedGroups, ", "))
		}
		return CredentialAccess{Scope: ScopeOrg}, nil
	}

	// ScopePersonal: strict per-user OpenBao custody.
	if uid, ok := ParseUserPrincipal(pc.Principal); ok {
		if ownerUID := pc.RequestedOwnerUID(); ownerUID != "" && ownerUID != uid {
			return CredentialAccess{}, fmt.Errorf("%w: user:%s may only access users/%s/*, never users/%s/*",
				ErrCrossUserAccess, uid, uid, ownerUID)
		}
		return CredentialAccess{
			Scope:              ScopePersonal,
			CredentialOwnerUID: uid,
			Delegated:          false,
		}, nil
	}

	// Autonomous / service principal accessing a personal subscription:
	// strictly requires explicit delegated_by: user:<uid> AND opt-in.
	delUID, ok := ParseUserPrincipal(pc.DelegatedBy)
	if !ok {
		return CredentialAccess{}, fmt.Errorf("%w: personal provider %q requires user:<uid> principal or explicit delegated_by: user:<uid>",
			ErrDelegationDenied, agent.EffectiveProvider())
	}
	if ownerUID := pc.RequestedOwnerUID(); ownerUID != "" && ownerUID != delUID {
		return CredentialAccess{}, fmt.Errorf("%w: delegated_by user:%s cannot access users/%s/*",
			ErrCrossUserAccess, delUID, ownerUID)
	}
	effPrincipal := cmp.Or(pc.Principal, "service:autonomous")
	if !optIn.Permits(effPrincipal) {
		return CredentialAccess{}, fmt.Errorf("%w: user:%s has not opted in to autonomous delegation for provider %q",
			ErrDelegationDenied, delUID, agent.EffectiveProvider())
	}
	return CredentialAccess{
		Scope:              ScopePersonal,
		CredentialOwnerUID: delUID,
		Delegated:          true,
	}, nil
}

// requestTenantHeader extracts the inbound tenant identifier from either the
// canonical X-Ortus-Tenant-ID header or the standard X-Tenant-ID header.
func requestTenantHeader(r *http.Request) string {
	if r == nil {
		return ""
	}
	return cmp.Or(
		strings.TrimSpace(r.Header.Get(HeaderTenantID)),
		strings.TrimSpace(r.Header.Get("X-Tenant-ID")),
	)
}

func parsePrincipalContextFromRequest(r *http.Request) PrincipalContext {
	q := r.URL.Query()
	principal := cmp.Or(
		strings.TrimSpace(r.Header.Get(HeaderPrincipal)),
		strings.TrimSpace(q.Get("principal")),
	)
	delegatedBy := cmp.Or(
		strings.TrimSpace(r.Header.Get(HeaderDelegatedBy)),
		strings.TrimSpace(q.Get("delegated_by")),
	)
	rawGroups := cmp.Or(
		strings.TrimSpace(r.Header.Get(HeaderPrincipalGroups)),
		strings.TrimSpace(q.Get("groups")),
	)
	var groups []string
	if rawGroups != "" {
		for part := range strings.SplitSeq(rawGroups, ",") {
			if g := strings.TrimSpace(part); g != "" && !slices.Contains(groups, g) {
				groups = append(groups, g)
			}
		}
	}
	mode := cmp.Or(
		strings.TrimSpace(r.Header.Get(HeaderSessionMode)),
		strings.TrimSpace(q.Get("session_mode")),
	)
	owner := cmp.Or(
		strings.TrimSpace(r.Header.Get(HeaderCredentialOwner)),
		strings.TrimSpace(q.Get("credential_owner")),
	)
	sessTok := strings.TrimSpace(r.Header.Get(HeaderSessionToken))
	tenantID := cmp.Or(
		TenantIDFromContext(r.Context()),
		requestTenantHeader(r),
	)
	return PrincipalContext{
		TenantID:       tenantID,
		Principal:      principal,
		DelegatedBy:    delegatedBy,
		Groups:         groups,
		SessionMode:    mode,
		RequestedOwner: owner,
		SessionToken:   secret.New(sessTok),
	}
}
