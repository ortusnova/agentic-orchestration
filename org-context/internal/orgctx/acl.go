package orgctx

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

const (
	ScopePublic          = "public"
	ScopeOperatorPrivate = "operator-private"
	WorkstreamPrefix     = "workstream:"
	SpacePrefix          = "space:"
	DefaultNamespace     = "default"
)

var (
	reTenantID     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	reWorkstreamID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	reSpaceID      = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	rePrincipal    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:@-]{0,127}$`)
	reGroup        = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$`)
	reNamespace    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$`)
)

// ACLError indicates an authorization or ACL validation violation.
type ACLError struct {
	Message string
}

func (e *ACLError) Error() string {
	return e.Message
}

// ValidateACLScope validates and normalizes an ACL scope string.
func ValidateACLScope(scope string) (string, error) {
	s := strings.TrimSpace(scope)
	if s == ScopePublic || s == ScopeOperatorPrivate {
		return s, nil
	}
	if wsID, ok := strings.CutPrefix(s, WorkstreamPrefix); ok {
		if wsID == "" || strings.Contains(wsID, "..") || !reWorkstreamID.MatchString(wsID) {
			return "", &ACLError{Message: fmt.Sprintf("invalid workstream acl_scope %q", scope)}
		}
		return WorkstreamPrefix + wsID, nil
	}
	if spID, ok := strings.CutPrefix(s, SpacePrefix); ok {
		if _, err := ValidateSpaceID(spID); err != nil {
			return "", err
		}
		return SpacePrefix + spID, nil
	}
	return "", &ACLError{Message: fmt.Sprintf("invalid acl_scope %q", scope)}
}

// ValidateTenantID validates a non-empty tenant identifier fail-closed.
func ValidateTenantID(id string) (string, error) {
	s := strings.TrimSpace(id)
	if s == "" || strings.Contains(s, "..") || !reTenantID.MatchString(s) {
		return "", &ACLError{Message: fmt.Sprintf("invalid tenant_id %q", id)}
	}
	return s, nil
}

// ValidateWorkstreamID validates a workstream identifier.
func ValidateWorkstreamID(id string) (string, error) {
	s := strings.TrimSpace(id)
	if s == "" || strings.Contains(s, "..") || !reWorkstreamID.MatchString(s) {
		return "", &ACLError{Message: fmt.Sprintf("invalid workstream_id %q", id)}
	}
	return s, nil
}

// ValidateSpaceID validates a non-empty WebDAV/OpenCloud space identifier.
func ValidateSpaceID(id string) (string, error) {
	s := strings.TrimSpace(id)
	if s == "" || strings.Contains(s, "..") || !reSpaceID.MatchString(s) {
		return "", &ACLError{Message: fmt.Sprintf("invalid space_id %q", id)}
	}
	return s, nil
}

// ValidateNamespace validates a namespace string.
func ValidateNamespace(ns string) (string, error) {
	s := strings.TrimSpace(ns)
	if s == "" || strings.Contains(s, "..") || !reNamespace.MatchString(s) {
		return "", &ACLError{Message: fmt.Sprintf("invalid namespace %q", ns)}
	}
	return s, nil
}

// NormalizePrincipal normalizes a principal identifier into "user:<name>" form.
func NormalizePrincipal(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	if !strings.Contains(s, ":") {
		s = "user:" + s
	}
	if strings.Contains(s, "..") || !rePrincipal.MatchString(s) {
		return "", &ACLError{Message: fmt.Sprintf("invalid principal %q", raw)}
	}
	return s, nil
}

// NormalizeGroups validates, trims, and deduplicates group names.
func NormalizeGroups(groups []string) ([]string, error) {
	if len(groups) == 0 {
		return []string{}, nil
	}
	out := make([]string, 0, len(groups))
	for _, g := range groups {
		s := strings.TrimSpace(g)
		if s == "" {
			continue
		}
		if strings.Contains(s, "..") || !reGroup.MatchString(s) {
			return nil, &ACLError{Message: fmt.Sprintf("invalid group %q", g)}
		}
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out, nil
}

// ValidateSpaceACL validates the invariants between acl_scope, space_id,
// owner_principal, and allowed_groups on any stored row.
func ValidateSpaceACL(aclScope, spaceID, ownerPrincipal string, allowedGroups []string) (string, string, string, []string, error) {
	normScope, err := ValidateACLScope(aclScope)
	if err != nil {
		return "", "", "", nil, err
	}
	sp := strings.TrimSpace(spaceID)
	if expected, ok := strings.CutPrefix(normScope, SpacePrefix); ok {
		if sp == "" {
			sp = expected
		} else if sp != expected {
			return "", "", "", nil, &ACLError{Message: fmt.Sprintf("acl_scope %q does not match space_id %q", normScope, sp)}
		}
	}
	if sp != "" {
		if _, err := ValidateSpaceID(sp); err != nil {
			return "", "", "", nil, err
		}
		if !strings.HasPrefix(normScope, SpacePrefix) {
			return "", "", "", nil, &ACLError{Message: fmt.Sprintf("space_id %q requires space:%s acl_scope", sp, sp)}
		}
	}
	normOwner, err := NormalizePrincipal(ownerPrincipal)
	if err != nil {
		return "", "", "", nil, err
	}
	normGroups, err := NormalizeGroups(allowedGroups)
	if err != nil {
		return "", "", "", nil, err
	}
	if sp != "" && normOwner == "" && len(normGroups) == 0 {
		return "", "", "", nil, &ACLError{Message: fmt.Sprintf("space %q requires owner_principal or non-empty allowed_groups", sp)}
	}
	return normScope, sp, normOwner, normGroups, nil
}

// CallerACL represents the fail-closed effective permissions of an MCP caller.
type CallerACL struct {
	TenantID   string
	Scopes     []string
	Namespaces []string // nil means all namespaces allowed
	Principal  string
	Groups     []string
	SpaceIDs   []string // nil means any accessible space (when HasSpaceIdentity)
}

// WithTenant returns a copy of a bound to a validated non-empty tenant ID.
func (a CallerACL) WithTenant(tenantID string) (CallerACL, error) {
	tid, err := ValidateTenantID(tenantID)
	if err != nil {
		return CallerACL{}, err
	}
	a.TenantID = tid
	return a, nil
}

// NewCallerACL constructs a validated CallerACL. Callers MUST bind an explicit
// verified TenantID via WithTenant before evaluating rows or querying stores;
// an unbound CallerACL (empty TenantID) fails closed.
func NewCallerACL(scopes, namespaces []string, principal string, groups, spaceIDs []string) (CallerACL, error) {
	normScopes := make([]string, 0, len(scopes))
	for _, sc := range scopes {
		v, err := ValidateACLScope(sc)
		if err != nil {
			return CallerACL{}, err
		}
		if !slices.Contains(normScopes, v) {
			normScopes = append(normScopes, v)
		}
	}
	var normNS []string
	if namespaces != nil {
		normNS = make([]string, 0, len(namespaces))
		for _, ns := range namespaces {
			v, err := ValidateNamespace(ns)
			if err != nil {
				return CallerACL{}, err
			}
			if !slices.Contains(normNS, v) {
				normNS = append(normNS, v)
			}
		}
	}
	normPrincipal, err := NormalizePrincipal(principal)
	if err != nil {
		return CallerACL{}, err
	}
	normGroups, err := NormalizeGroups(groups)
	if err != nil {
		return CallerACL{}, err
	}
	var normSpaceIDs []string
	if spaceIDs != nil {
		normSpaceIDs = make([]string, 0, len(spaceIDs))
		for _, sp := range spaceIDs {
			v, err := ValidateSpaceID(sp)
			if err != nil {
				return CallerACL{}, err
			}
			if !slices.Contains(normSpaceIDs, v) {
				normSpaceIDs = append(normSpaceIDs, v)
			}
		}
	}
	return CallerACL{
		Scopes:     normScopes,
		Namespaces: normNS,
		Principal:  normPrincipal,
		Groups:     normGroups,
		SpaceIDs:   normSpaceIDs,
	}, nil
}

// HasSpaceIdentity reports whether the caller has a principal or group identity
// that can match space-scoped rows.
func (a CallerACL) HasSpaceIdentity() bool {
	return a.Principal != "" || len(a.Groups) > 0
}

// AllowsSpace checks whether the caller can access a space-scoped record.
func (a CallerACL) AllowsSpace(spaceID, ownerPrincipal string, allowedGroups []string) bool {
	if spaceID == "" || !a.HasSpaceIdentity() {
		return false
	}
	if a.SpaceIDs != nil && !slices.Contains(a.SpaceIDs, spaceID) {
		return false
	}
	if ownerPrincipal != "" && a.Principal != "" && ownerPrincipal == a.Principal {
		return true
	}
	for _, g := range allowedGroups {
		if slices.Contains(a.Groups, g) {
			return true
		}
	}
	return false
}

// AllowsRow performs defense-in-depth authorization checks on any stored row,
// enforcing strict fail-closed tenant isolation across all scopes (including
// public and operator-private).
func (a CallerACL) AllowsRow(tenantID, aclScope, namespace, spaceID, ownerPrincipal string, allowedGroups []string) bool {
	if a.TenantID == "" || tenantID == "" || a.TenantID != tenantID {
		return false
	}
	if a.Namespaces != nil && !slices.Contains(a.Namespaces, namespace) {
		return false
	}
	if spaceID != "" || strings.HasPrefix(aclScope, SpacePrefix) {
		sp := spaceID
		if sp == "" {
			sp = strings.TrimPrefix(aclScope, SpacePrefix)
		}
		return a.AllowsSpace(sp, ownerPrincipal, allowedGroups)
	}
	if a.SpaceIDs != nil {
		// Explicitly narrowed to space_ids: non-space rows are excluded.
		return false
	}
	return slices.Contains(a.Scopes, aclScope)
}

// CallerACLForPublic builds a public-only CallerACL with optional space identity.
func CallerACLForPublic(principal string, groups []string) (CallerACL, error) {
	return NewCallerACL([]string{ScopePublic}, nil, principal, groups, nil)
}

// CallerACLForWorkstream builds a workstream-scoped CallerACL (never operator-private).
func CallerACLForWorkstream(workstreamID string, includePublic bool, principal string, groups []string) (CallerACL, error) {
	wsID, err := ValidateWorkstreamID(workstreamID)
	if err != nil {
		return CallerACL{}, err
	}
	scopes := make([]string, 0, 2)
	if includePublic {
		scopes = append(scopes, ScopePublic)
	}
	scopes = append(scopes, WorkstreamPrefix+wsID)
	return NewCallerACL(scopes, nil, principal, groups, nil)
}

// CallerACLForOperator builds an operator CallerACL (public + operator-private + optional workstreams).
func CallerACLForOperator(workstreamIDs []string, includePublic bool, principal string, groups []string) (CallerACL, error) {
	scopes := make([]string, 0, 2+len(workstreamIDs))
	if includePublic {
		scopes = append(scopes, ScopePublic)
	}
	scopes = append(scopes, ScopeOperatorPrivate)
	for _, ws := range workstreamIDs {
		wsID, err := ValidateWorkstreamID(ws)
		if err != nil {
			return CallerACL{}, err
		}
		scopes = append(scopes, WorkstreamPrefix+wsID)
	}
	return NewCallerACL(scopes, nil, principal, groups, nil)
}

// CallerACLForUser builds a forward-auth user CallerACL (public + principal/groups space access).
func CallerACLForUser(principal string, groups []string, includePublic bool) (CallerACL, error) {
	var scopes []string
	if includePublic {
		scopes = []string{ScopePublic}
	}
	return NewCallerACL(scopes, nil, principal, groups, nil)
}
