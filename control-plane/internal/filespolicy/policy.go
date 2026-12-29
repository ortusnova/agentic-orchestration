// Package filespolicy implements fail-closed files:// Space ACL validation,
// workclasses.json x IdP group session profile resolution, multi-scheme
// workspace binding validation (files://, git://, scratch://), and
// HMAC-SHA256 signed WebDAV capability grants backed by pkg/workclass.
package filespolicy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// Workspace schemes, access modes, and hard fail-closed bounds matching
// workbench/src/workbench/{files_policy,session_profiles}.py and
// worker-daemon/internal/workspace/files_provider.go.
const (
	FilesScheme   = "files"
	GitScheme     = "git"
	ScratchScheme = "scratch"
	LocalScheme   = "local"

	ModeReadOnly  = "ro"
	ModeReadWrite = "rw"

	DefaultMaxWorkspaceMB     = 256
	HardMaxWorkspaceMB        = 4096
	MinTokenTTLSeconds        = 60
	MaxTokenTTLSeconds        = 3600
	DefaultTokenTTLSeconds    = 900
	DefaultMaxBindings        = 4
	DefaultIdleTimeoutSeconds = 900
	DefaultMountPath          = "/workspace"

	PathValidateBindings = "/api/v1/sessions/validate-bindings"
	PathCapabilityGrants = "/api/v1/sessions/capability-grants"

	maxPolicyFileBytes = 1 << 20
)

var (
	spaceRe       = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	principalRe   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:@-]{0,127}$`)
	groupRe       = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$`)
	profileRe     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	mountPathRe   = regexp.MustCompile(`^/[a-zA-Z0-9._/-]{1,128}$`)
	gitHostRe     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9.-]{0,127}$`)
	gitSegRe      = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	gitRefRe      = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}$`)
	scratchNameRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	scopeRe       = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$`)
)

// PolicyError is a fail-closed validation or authorization refusal carrying
// the HTTP status code and machine-readable error code.
type PolicyError struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *PolicyError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func newPolicyError(status int, code, message string) *PolicyError {
	return &PolicyError{Status: status, Code: code, Message: message}
}

// Caller represents an authenticated caller identity and IdP/Authentik groups.
type Caller struct {
	Principal  string
	Username   string
	Groups     []string
	IsApprover bool
	AuthMode   string
}

// NormalizePrincipal normalizes a username or principal into canonical
// "user:<name>" form, failing closed on traversal or invalid syntax.
func NormalizePrincipal(raw string) (string, error) {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return "", nil
	}
	if !strings.HasPrefix(cleaned, "user:") {
		cleaned = "user:" + cleaned
	}
	if strings.Contains(cleaned, "..") || !principalRe.MatchString(cleaned) {
		return "", fmt.Errorf("invalid principal %q", raw)
	}
	return cleaned, nil
}

func validateGroup(raw string) (string, error) {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" || strings.Contains(cleaned, "..") || !groupRe.MatchString(cleaned) {
		return "", fmt.Errorf("invalid group name %q", raw)
	}
	return cleaned, nil
}

func hasControlOrBackslash(v string) bool {
	for i := range len(v) {
		b := v[i]
		if b < 0x20 || b == 0x7f || b == '\\' {
			return true
		}
	}
	return false
}

func hasEncodedTraversal(v string) bool {
	lower := strings.ToLower(v)
	for _, seq := range []string{"%2e", "%2f", "%5c", "%00", "%25"} {
		if strings.Contains(lower, seq) {
			return true
		}
	}
	return false
}

func validateSubpathSegments(subpath string) (string, error) {
	if subpath == "" {
		return "", nil
	}
	if hasControlOrBackslash(subpath) || hasEncodedTraversal(subpath) {
		return "", newPolicyError(400, "path_traversal", fmt.Sprintf("unsafe subpath %q", subpath))
	}
	trimmed := strings.Trim(subpath, "/")
	if trimmed == "" {
		return "", nil
	}
	if strings.Contains(trimmed, "//") {
		return "", newPolicyError(400, "path_traversal", fmt.Sprintf("empty segment in subpath %q", subpath))
	}
	parts := strings.Split(trimmed, "/")
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." || strings.ContainsAny(seg, `/\`) {
			return "", newPolicyError(400, "path_traversal", fmt.Sprintf("forbidden path segment %q", seg))
		}
	}
	canonical := strings.Join(parts, "/")
	if path.Clean("/"+canonical) != "/"+canonical {
		return "", newPolicyError(400, "path_traversal", fmt.Sprintf("non-canonical subpath %q", subpath))
	}
	return canonical, nil
}

func subpathWithinPrefixes(subpath string, prefixes []string) bool {
	if len(prefixes) == 0 {
		return true
	}
	for _, rawPrefix := range prefixes {
		prefix, err := validateSubpathSegments(rawPrefix)
		if err != nil {
			continue
		}
		if prefix == "" {
			return true
		}
		if subpath == prefix || strings.HasPrefix(subpath, prefix+"/") {
			return true
		}
	}
	return false
}

// ValidateMountPath validates and canonicalizes a sandbox mount path.
func ValidateMountPath(raw string) (string, error) {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return DefaultMountPath, nil
	}
	if hasControlOrBackslash(cleaned) || hasEncodedTraversal(cleaned) || strings.Contains(cleaned, "..") || strings.Contains(cleaned, "//") {
		return "", newPolicyError(400, "invalid_mount_path", fmt.Sprintf("unsafe mount_path %q", raw))
	}
	if !mountPathRe.MatchString(cleaned) || path.Clean(cleaned) != cleaned {
		return "", newPolicyError(400, "invalid_mount_path", fmt.Sprintf("non-canonical mount_path %q", raw))
	}
	return cleaned, nil
}

// ParsedFilesURI is the canonical representation of files://<space>[/<subpath>].
type ParsedFilesURI struct {
	Space   string
	Subpath string
}

// CanonicalURI returns the normalized files:// URI.
func (p ParsedFilesURI) CanonicalURI() string {
	if p.Subpath != "" {
		return FilesScheme + "://" + p.Space + "/" + p.Subpath
	}
	return FilesScheme + "://" + p.Space
}

// ParseFilesURI parses and strictly validates a files://<space>[/<subpath>] URI fail-closed.
func ParseFilesURI(raw string) (ParsedFilesURI, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ParsedFilesURI{}, newPolicyError(400, "invalid_uri", "files:// URI must not be empty")
	}
	if hasControlOrBackslash(trimmed) || hasEncodedTraversal(trimmed) {
		return ParsedFilesURI{}, newPolicyError(400, "path_traversal", "unsafe characters or encoded traversal in files:// URI")
	}
	if strings.ContainsAny(trimmed, "?#") {
		return ParsedFilesURI{}, newPolicyError(400, "invalid_uri", "query strings and fragments are forbidden in files:// URI")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return ParsedFilesURI{}, newPolicyError(400, "invalid_uri", "malformed files:// URI")
	}
	if !strings.EqualFold(u.Scheme, FilesScheme) {
		return ParsedFilesURI{}, newPolicyError(400, "invalid_uri", fmt.Sprintf("expected files:// scheme, got %q", u.Scheme))
	}
	if u.User != nil {
		return ParsedFilesURI{}, newPolicyError(400, "invalid_uri", "embedded credentials are forbidden in files:// URI")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return ParsedFilesURI{}, newPolicyError(400, "invalid_uri", "query strings and fragments are forbidden in files:// URI")
	}
	if strings.Contains(u.Host, ":") {
		return ParsedFilesURI{}, newPolicyError(400, "invalid_uri", "ports are forbidden in files:// space identifier")
	}
	space := u.Host
	if space == "" || space == "." || space == ".." || strings.Contains(space, "..") || !spaceRe.MatchString(space) {
		return ParsedFilesURI{}, newPolicyError(400, "invalid_uri", fmt.Sprintf("invalid space identifier %q", space))
	}

	rawPath := u.RawPath
	if rawPath == "" {
		rawPath = u.Path
	}
	if rawPath == "" || rawPath == "/" {
		return ParsedFilesURI{Space: space}, nil
	}
	if !strings.HasPrefix(rawPath, "/") {
		return ParsedFilesURI{}, newPolicyError(400, "invalid_uri", fmt.Sprintf("malformed files:// path %q", rawPath))
	}

	// Allow a single trailing slash (files://alice/project/), reject "//".
	body := rawPath[1:]
	body = strings.TrimSuffix(body, "/")
	if body == "" {
		return ParsedFilesURI{Space: space}, nil
	}
	if strings.HasSuffix(body, "/") || strings.Contains(body, "//") {
		return ParsedFilesURI{}, newPolicyError(400, "path_traversal", fmt.Sprintf("empty path segment in %q", raw))
	}

	rawSegs := strings.Split(body, "/")
	cleanSegs := make([]string, 0, len(rawSegs))
	for _, rawSeg := range rawSegs {
		if hasEncodedTraversal(rawSeg) {
			return ParsedFilesURI{}, newPolicyError(400, "path_traversal", fmt.Sprintf("encoded traversal in segment %q", rawSeg))
		}
		decoded, decErr := url.PathUnescape(rawSeg)
		if decErr != nil {
			return ParsedFilesURI{}, newPolicyError(400, "path_traversal", fmt.Sprintf("invalid percent-encoding in segment %q", rawSeg))
		}
		if decoded == "" || decoded == "." || decoded == ".." || strings.ContainsAny(decoded, `/\`) || hasControlOrBackslash(decoded) {
			return ParsedFilesURI{}, newPolicyError(400, "path_traversal", fmt.Sprintf("forbidden path segment %q", decoded))
		}
		cleanSegs = append(cleanSegs, decoded)
	}

	canonical := strings.Join(cleanSegs, "/")
	if path.Clean("/"+canonical) != "/"+canonical {
		return ParsedFilesURI{}, newPolicyError(400, "path_traversal", fmt.Sprintf("non-canonical subpath %q", canonical))
	}
	return ParsedFilesURI{Space: space, Subpath: canonical}, nil
}

// ParsedWorkspaceURI holds the canonicalized components of a files://, git://,
// or scratch:// workspace URI.
type ParsedWorkspaceURI struct {
	Scheme       string
	CanonicalURI string
	Space        string
	Subpath      string
	GitHost      string
	GitOwner     string
	GitRepo      string
	GitRef       string
	RepoSlug     string
	ScratchName  string
}

// ValidateWorkspaceURI parses and validates a files://, git://, or scratch://
// workspace URI fail-closed.
func ValidateWorkspaceURI(raw string) (ParsedWorkspaceURI, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "workspace URI is required")
	}
	if hasControlOrBackslash(trimmed) || hasEncodedTraversal(trimmed) {
		return ParsedWorkspaceURI{}, newPolicyError(400, "path_traversal", fmt.Sprintf("unsafe characters in workspace URI %q", raw))
	}
	if strings.ContainsAny(trimmed, "?#") {
		return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "query strings and fragments are forbidden in workspace URI")
	}

	u, err := url.Parse(trimmed)
	if err != nil {
		return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "malformed workspace URI")
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case FilesScheme:
		parsed, ferr := ParseFilesURI(trimmed)
		if ferr != nil {
			return ParsedWorkspaceURI{}, ferr
		}
		return ParsedWorkspaceURI{
			Scheme:       FilesScheme,
			CanonicalURI: parsed.CanonicalURI(),
			Space:        parsed.Space,
			Subpath:      parsed.Subpath,
		}, nil

	case ScratchScheme:
		if u.User != nil {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "embedded credentials are forbidden in workspace URI")
		}
		if strings.Contains(u.Host, ":") {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "ports are forbidden in workspace URI")
		}
		if u.Path != "" && u.Path != "/" {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "subpaths are forbidden in scratch:// URI")
		}
		name := u.Host
		if !scratchNameRe.MatchString(name) || strings.Contains(name, "..") {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", fmt.Sprintf("invalid scratch name %q", name))
		}
		return ParsedWorkspaceURI{
			Scheme:       ScratchScheme,
			CanonicalURI: ScratchScheme + "://" + name,
			ScratchName:  name,
		}, nil

	case GitScheme:
		if u.User != nil {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "embedded credentials are forbidden in workspace URI")
		}
		if strings.Contains(u.Host, ":") {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "ports are forbidden in workspace URI")
		}
		host := u.Host
		if !gitHostRe.MatchString(host) || strings.Contains(host, "..") {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", fmt.Sprintf("invalid git host %q", host))
		}
		pathBody := strings.Trim(u.Path, "/")
		if pathBody == "" || strings.Contains(pathBody, "//") {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "git:// URI must have the form git://<host>/<owner>/<repo>[@<ref>]")
		}
		segs := strings.Split(pathBody, "/")
		if len(segs) != 2 {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "git:// URI must have the form git://<host>/<owner>/<repo>[@<ref>]")
		}
		owner := segs[0]
		if !gitSegRe.MatchString(owner) || strings.Contains(owner, "..") {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", fmt.Sprintf("invalid git owner %q", owner))
		}
		repoPart, ref, hasRef := strings.Cut(segs[1], "@")
		repo := strings.TrimSuffix(repoPart, ".git")
		if !gitSegRe.MatchString(repo) || strings.Contains(repo, "..") {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", fmt.Sprintf("invalid git repo %q", repo))
		}
		canonical := fmt.Sprintf("git://%s/%s/%s", host, owner, repo)
		if hasRef {
			if ref == "" || strings.HasPrefix(ref, "-") || strings.Contains(ref, "..") || !gitRefRe.MatchString(ref) {
				return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", fmt.Sprintf("invalid git ref %q", ref))
			}
			canonical += "@" + ref
		}
		return ParsedWorkspaceURI{
			Scheme:       GitScheme,
			CanonicalURI: canonical,
			GitHost:      host,
			GitOwner:     owner,
			GitRepo:      repo,
			GitRef:       ref,
			RepoSlug:     owner + "/" + repo,
		}, nil

	case LocalScheme:
		after, ok := strings.CutPrefix(trimmed, LocalScheme+"://")
		if !ok || after == "" {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", "local:// URI must include an absolute path")
		}
		if !strings.HasPrefix(after, "/") {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", fmt.Sprintf("local:// path must be absolute: %q", raw))
		}
		for seg := range strings.SplitSeq(after, "/") {
			if seg == ".." {
				return ParsedWorkspaceURI{}, newPolicyError(400, "path_traversal", fmt.Sprintf("traversal segment in local:// URI %q", raw))
			}
		}
		cleanPath := path.Clean(after)
		if !strings.HasPrefix(cleanPath, "/") || cleanPath == "/" {
			return ParsedWorkspaceURI{}, newPolicyError(400, "invalid_workspace_uri", fmt.Sprintf("local:// path must name a non-root directory: %q", raw))
		}
		return ParsedWorkspaceURI{
			Scheme:       LocalScheme,
			CanonicalURI: LocalScheme + "://" + cleanPath,
			Subpath:      cleanPath,
		}, nil

	default:
		return ParsedWorkspaceURI{}, newPolicyError(400, "unsupported_workspace_scheme", fmt.Sprintf("unsupported workspace scheme %q; expected one of git, scratch, files, local", scheme))
	}
}

// SpaceACLRule defines IdP user/group ACL entitlements for one OpenCloud Space.
type SpaceACLRule struct {
	Space             string    `json:"space,omitempty"`
	OwnerPrincipal    string    `json:"owner_principal,omitempty"`
	AllowedPrincipals []string  `json:"allowed_principals,omitempty"`
	WritePrincipals   []string  `json:"write_principals,omitempty"`
	AllowedGroups     []string  `json:"allowed_groups,omitempty"`
	WriteGroups       *[]string `json:"write_groups,omitempty"`
	GroupAccess       string    `json:"group_access,omitempty"`
	AllowedSubpaths   []string  `json:"allowed_subpaths,omitempty"`
}

// NormalizeAndValidate validates and normalizes a SpaceACLRule fail-closed.
func (r *SpaceACLRule) NormalizeAndValidate(spaceID string) error {
	space := strings.TrimSpace(spaceID)
	if space == "" {
		space = strings.TrimSpace(r.Space)
	}
	if space == "" || space == "." || space == ".." || strings.Contains(space, "..") || !spaceRe.MatchString(space) {
		return fmt.Errorf("filespolicy: invalid space identifier %q", space)
	}
	r.Space = space

	if strings.TrimSpace(r.OwnerPrincipal) != "" {
		owner, err := NormalizePrincipal(r.OwnerPrincipal)
		if err != nil {
			return fmt.Errorf("filespolicy: space %q owner_principal: %w", space, err)
		}
		r.OwnerPrincipal = owner
	} else {
		r.OwnerPrincipal = ""
	}

	allowedP, err := normalizePrincipalList(r.AllowedPrincipals)
	if err != nil {
		return fmt.Errorf("filespolicy: space %q allowed_principals: %w", space, err)
	}
	r.AllowedPrincipals = allowedP

	writeP, err := normalizePrincipalList(r.WritePrincipals)
	if err != nil {
		return fmt.Errorf("filespolicy: space %q write_principals: %w", space, err)
	}
	r.WritePrincipals = writeP

	allowedG, err := normalizeGroupList(r.AllowedGroups)
	if err != nil {
		return fmt.Errorf("filespolicy: space %q allowed_groups: %w", space, err)
	}
	r.AllowedGroups = allowedG

	ga := strings.ToLower(strings.TrimSpace(r.GroupAccess))
	if ga == "" {
		ga = ModeReadWrite
	}
	if ga != ModeReadOnly && ga != ModeReadWrite {
		return fmt.Errorf("filespolicy: space %q group_access must be 'ro' or 'rw'", space)
	}
	r.GroupAccess = ga

	if r.WriteGroups != nil {
		wg, werr := normalizeGroupList(*r.WriteGroups)
		if werr != nil {
			return fmt.Errorf("filespolicy: space %q write_groups: %w", space, werr)
		}
		r.WriteGroups = &wg
	}

	if len(r.AllowedSubpaths) > 0 {
		normSub := make([]string, 0, len(r.AllowedSubpaths))
		for _, sp := range r.AllowedSubpaths {
			clean, serr := validateSubpathSegments(sp)
			if serr != nil {
				return fmt.Errorf("filespolicy: space %q invalid allowed_subpath %q: %w", space, sp, serr)
			}
			normSub = append(normSub, clean)
		}
		r.AllowedSubpaths = normSub
	}

	if r.OwnerPrincipal == "" && len(r.AllowedPrincipals) == 0 && len(r.AllowedGroups) == 0 {
		return fmt.Errorf("filespolicy: space %q must declare owner_principal, allowed_principals, or allowed_groups", space)
	}
	return nil
}

// EffectiveWriteGroups returns the set of groups authorized for rw access.
func (r SpaceACLRule) EffectiveWriteGroups() []string {
	if r.WriteGroups != nil {
		return slices.Clone(*r.WriteGroups)
	}
	if r.GroupAccess == ModeReadWrite {
		return slices.Clone(r.AllowedGroups)
	}
	return nil
}

// Permits reports whether (principal, groups) is entitled to mode on subpath.
func (r SpaceACLRule) Permits(principal string, groups []string, mode, subpath string) bool {
	if principal == "" && len(groups) == 0 {
		return false
	}
	if mode != ModeReadOnly && mode != ModeReadWrite {
		return false
	}
	if !subpathWithinPrefixes(subpath, r.AllowedSubpaths) {
		return false
	}
	if r.OwnerPrincipal != "" && principal != "" && principal == r.OwnerPrincipal {
		return true
	}
	writeGroups := r.EffectiveWriteGroups()
	if mode == ModeReadOnly {
		if principal != "" && (slices.Contains(r.AllowedPrincipals, principal) || slices.Contains(r.WritePrincipals, principal)) {
			return true
		}
		for _, g := range groups {
			if slices.Contains(r.AllowedGroups, g) || slices.Contains(writeGroups, g) {
				return true
			}
		}
		return false
	}
	// mode == ModeReadWrite
	if principal != "" && slices.Contains(r.WritePrincipals, principal) {
		return true
	}
	for _, g := range groups {
		if slices.Contains(writeGroups, g) {
			return true
		}
	}
	return false
}

// SessionProfile declares the policy bounds for one interactive session profile,
// unifying files_policy.py and session_profiles.py rules.
type SessionProfile struct {
	Name                    string              `json:"name,omitempty"`
	WorkClass               string              `json:"workclass,omitempty"`
	AllowedModes            []string            `json:"allowed_modes,omitempty"`
	AllowFilesBindings      *bool               `json:"allow_files_bindings,omitempty"`
	AllowedSchemes          []string            `json:"allowed_schemes,omitempty"`
	AllowedSpaces           []string            `json:"allowed_spaces,omitempty"`
	AllowedSubpaths         []string            `json:"allowed_subpaths,omitempty"`
	MaxWorkspaceMB          int                 `json:"max_workspace_mb,omitempty"`
	MaxBindings             *int                `json:"max_bindings,omitempty"`
	TokenTTLSeconds         int                 `json:"token_ttl_seconds,omitempty"`
	IdleTimeoutSeconds      int                 `json:"idle_timeout_seconds,omitempty"`
	RequiredGroups          []string            `json:"required_groups,omitempty"`
	AllowedGroups           []string            `json:"allowed_groups,omitempty"`
	AllowNested             bool                `json:"allow_nested,omitempty"`
	DefaultNested           bool                `json:"default_nested,omitempty"`
	AutoAllowWorkspaceTools *bool               `json:"auto_allow_workspace_tools,omitempty"`
	AutoAllowPaths          []string            `json:"auto_allow_paths,omitempty"`
	ProtectedPaths          []string            `json:"protected_paths,omitempty"`
	AllowedExternalScopes   []string            `json:"allowed_external_scopes,omitempty"`
	GroupExternalScopes     map[string][]string `json:"group_external_scopes,omitempty"`
	AllowedModels           []string            `json:"allowed_models,omitempty"`

	// modesSet tracks whether allowed_modes was explicitly supplied (so explicit []
	// means "no modes permitted" rather than defaulting to ["ro"]).
	modesSet bool
}

// FilesBindingsAllowed reports whether files:// bindings are allowed for p.
func (p SessionProfile) FilesBindingsAllowed() bool {
	if p.AllowFilesBindings == nil {
		return true
	}
	return *p.AllowFilesBindings
}

// WorkspaceToolsAutoAllowed reports whether workspace tools inside auto_allow_paths are auto-allowed.
func (p SessionProfile) WorkspaceToolsAutoAllowed() bool {
	if p.AutoAllowWorkspaceTools == nil {
		return true
	}
	return *p.AutoAllowWorkspaceTools
}

// EffectiveMaxBindings returns the maximum binding count allowed by p.
func (p SessionProfile) EffectiveMaxBindings() int {
	if p.MaxBindings == nil {
		return DefaultMaxBindings
	}
	return *p.MaxBindings
}

// EffectiveRequiredGroups returns the deduplicated union of RequiredGroups and AllowedGroups.
func (p SessionProfile) EffectiveRequiredGroups() []string {
	out := make([]string, 0, len(p.RequiredGroups)+len(p.AllowedGroups))
	for _, g := range p.RequiredGroups {
		if !slices.Contains(out, g) {
			out = append(out, g)
		}
	}
	for _, g := range p.AllowedGroups {
		if !slices.Contains(out, g) {
			out = append(out, g)
		}
	}
	return out
}

// NormalizeAndValidate validates and normalizes a SessionProfile fail-closed.
func (p *SessionProfile) NormalizeAndValidate(name string, maxTTL int) error {
	cleanName := strings.TrimSpace(name)
	if cleanName == "" {
		cleanName = strings.TrimSpace(p.Name)
	}
	if cleanName == "" || !profileRe.MatchString(cleanName) {
		return fmt.Errorf("filespolicy: invalid session profile name %q", cleanName)
	}
	p.Name = cleanName
	p.WorkClass = strings.TrimSpace(p.WorkClass)

	if !p.modesSet && p.AllowedModes == nil {
		p.AllowedModes = []string{ModeReadOnly}
	} else {
		normModes := make([]string, 0, len(p.AllowedModes))
		for _, m := range p.AllowedModes {
			cm := strings.ToLower(strings.TrimSpace(m))
			if cm == "" {
				continue
			}
			if cm != ModeReadOnly && cm != ModeReadWrite {
				return fmt.Errorf("filespolicy: session profile %q: invalid mode %q", cleanName, m)
			}
			if !slices.Contains(normModes, cm) {
				normModes = append(normModes, cm)
			}
		}
		p.AllowedModes = normModes
	}

	if len(p.AllowedSchemes) == 0 {
		p.AllowedSchemes = []string{FilesScheme, GitScheme, ScratchScheme}
	} else {
		normSchemes := make([]string, 0, len(p.AllowedSchemes))
		for _, sc := range p.AllowedSchemes {
			cs := strings.ToLower(strings.TrimSpace(sc))
			if cs == "" {
				continue
			}
			if cs != FilesScheme && cs != GitScheme && cs != ScratchScheme && cs != LocalScheme {
				return fmt.Errorf("filespolicy: session profile %q: unsupported scheme %q", cleanName, sc)
			}
			if !slices.Contains(normSchemes, cs) {
				normSchemes = append(normSchemes, cs)
			}
		}
		p.AllowedSchemes = normSchemes
	}

	if p.MaxWorkspaceMB == 0 {
		p.MaxWorkspaceMB = DefaultMaxWorkspaceMB
	}
	if p.MaxWorkspaceMB <= 0 || p.MaxWorkspaceMB > HardMaxWorkspaceMB {
		return fmt.Errorf("filespolicy: session profile %q: max_workspace_mb must be between 1 and %d", cleanName, HardMaxWorkspaceMB)
	}

	if p.MaxBindings != nil && *p.MaxBindings < 0 {
		return fmt.Errorf("filespolicy: session profile %q: max_bindings must be >= 0", cleanName)
	}

	if maxTTL <= 0 || maxTTL > MaxTokenTTLSeconds {
		maxTTL = MaxTokenTTLSeconds
	}
	if p.TokenTTLSeconds == 0 {
		p.TokenTTLSeconds = min(DefaultTokenTTLSeconds, maxTTL)
	}
	if p.TokenTTLSeconds < MinTokenTTLSeconds || p.TokenTTLSeconds > maxTTL {
		return fmt.Errorf("filespolicy: session profile %q: token_ttl_seconds must be between %d and %d", cleanName, MinTokenTTLSeconds, maxTTL)
	}

	if p.IdleTimeoutSeconds == 0 {
		p.IdleTimeoutSeconds = DefaultIdleTimeoutSeconds
	}
	if p.IdleTimeoutSeconds < 1 {
		return fmt.Errorf("filespolicy: session profile %q: idle_timeout_seconds must be >= 1", cleanName)
	}

	reqGroups, err := normalizeGroupList(p.RequiredGroups)
	if err != nil {
		return fmt.Errorf("filespolicy: session profile %q required_groups: %w", cleanName, err)
	}
	p.RequiredGroups = reqGroups

	allowGroups, err := normalizeGroupList(p.AllowedGroups)
	if err != nil {
		return fmt.Errorf("filespolicy: session profile %q allowed_groups: %w", cleanName, err)
	}
	p.AllowedGroups = allowGroups

	if len(p.AllowedSpaces) > 0 {
		normSpaces := make([]string, 0, len(p.AllowedSpaces))
		for _, sp := range p.AllowedSpaces {
			cs := strings.TrimSpace(sp)
			if cs == "$self" || (cs != "" && spaceRe.MatchString(cs)) {
				if !slices.Contains(normSpaces, cs) {
					normSpaces = append(normSpaces, cs)
				}
			} else {
				return fmt.Errorf("filespolicy: session profile %q: invalid allowed_space %q", cleanName, sp)
			}
		}
		p.AllowedSpaces = normSpaces
	}

	if len(p.AllowedSubpaths) > 0 {
		normSub := make([]string, 0, len(p.AllowedSubpaths))
		for _, sp := range p.AllowedSubpaths {
			clean, serr := validateSubpathSegments(sp)
			if serr != nil {
				return fmt.Errorf("filespolicy: session profile %q: invalid allowed_subpath %q: %w", cleanName, sp, serr)
			}
			normSub = append(normSub, clean)
		}
		p.AllowedSubpaths = normSub
	}

	if len(p.AutoAllowPaths) == 0 {
		p.AutoAllowPaths = []string{DefaultMountPath}
	} else {
		normPaths := make([]string, 0, len(p.AutoAllowPaths))
		for _, ap := range p.AutoAllowPaths {
			clean, perr := ValidateMountPath(ap)
			if perr != nil {
				return fmt.Errorf("filespolicy: session profile %q: invalid auto_allow_path %q: %w", cleanName, ap, perr)
			}
			if !slices.Contains(normPaths, clean) {
				normPaths = append(normPaths, clean)
			}
		}
		p.AutoAllowPaths = normPaths
	}

	for _, pat := range p.ProtectedPaths {
		if verr := workclass.ValidateGlob(pat); verr != nil {
			return fmt.Errorf("filespolicy: session profile %q: invalid protected_paths glob %q: %w", cleanName, pat, verr)
		}
	}

	if len(p.AllowedExternalScopes) > 0 {
		normScopes := make([]string, 0, len(p.AllowedExternalScopes))
		for _, sc := range p.AllowedExternalScopes {
			cs := strings.TrimSpace(sc)
			if cs == "" {
				continue
			}
			if !scopeRe.MatchString(cs) {
				return fmt.Errorf("filespolicy: session profile %q: invalid external scope %q", cleanName, sc)
			}
			if !slices.Contains(normScopes, cs) {
				normScopes = append(normScopes, cs)
			}
		}
		p.AllowedExternalScopes = normScopes
	}

	if len(p.GroupExternalScopes) > 0 {
		cleanMap := make(map[string][]string, len(p.GroupExternalScopes))
		for grp, scopes := range p.GroupExternalScopes {
			cg, gerr := validateGroup(grp)
			if gerr != nil {
				return fmt.Errorf("filespolicy: session profile %q group_external_scopes: %w", cleanName, gerr)
			}
			norm := make([]string, 0, len(scopes))
			for _, sc := range scopes {
				cs := strings.TrimSpace(sc)
				if cs == "" {
					continue
				}
				if !scopeRe.MatchString(cs) {
					return fmt.Errorf("filespolicy: session profile %q group %q: invalid external scope %q", cleanName, cg, sc)
				}
				if !slices.Contains(norm, cs) {
					norm = append(norm, cs)
				}
			}
			cleanMap[cg] = norm
		}
		p.GroupExternalScopes = cleanMap
	}

	if len(p.AllowedModels) > 0 {
		normModels := make([]string, 0, len(p.AllowedModels))
		for _, m := range p.AllowedModels {
			cm := strings.TrimSpace(m)
			if cm != "" && !slices.Contains(normModels, cm) {
				normModels = append(normModels, cm)
			}
		}
		p.AllowedModels = normModels
	}

	return nil
}

// PolicyConfig is the declarative files-policy.json configuration combining
// session_profiles, OpenCloud Space ACL rules, TTL ceilings, and optional
// signing secret configuration.
type PolicyConfig struct {
	SessionProfiles    map[string]SessionProfile `json:"session_profiles"`
	Spaces             map[string]SpaceACLRule   `json:"spaces"`
	MaxTokenTTLSeconds int                       `json:"max_token_ttl_seconds,omitempty"`
	SigningSecret      string                    `json:"signing_secret,omitempty"`
	SigningSecretFile  string                    `json:"signing_secret_file,omitempty"`
}

// ResolveSigningSecret returns the configured signing secret (inline or from
// SigningSecretFile), or "" if neither is configured.
func (c PolicyConfig) ResolveSigningSecret() (string, error) {
	if s := strings.TrimSpace(c.SigningSecret); s != "" {
		return s, nil
	}
	if p := strings.TrimSpace(c.SigningSecretFile); p != "" {
		raw, err := os.ReadFile(p) // #nosec G304,G703 -- trusted operator signing secret file path
		if err != nil {
			return "", fmt.Errorf("filespolicy: read signing_secret_file: %w", err)
		}
		s := strings.TrimSpace(string(raw))
		if s == "" {
			return "", errors.New("filespolicy: signing_secret_file is empty")
		}
		return s, nil
	}
	return "", nil
}

// LoadPolicyFile reads and strictly validates a declarative files-policy.json file.
func LoadPolicyFile(filePath string) (PolicyConfig, error) {
	raw, err := os.ReadFile(filePath) // #nosec G304,G703 -- trusted operator policy file path
	if err != nil {
		return PolicyConfig{}, fmt.Errorf("filespolicy: read %s: %w", filePath, err)
	}
	if len(raw) > maxPolicyFileBytes {
		return PolicyConfig{}, fmt.Errorf("filespolicy: %s exceeds %d bytes", filePath, maxPolicyFileBytes)
	}
	return ParsePolicyJSON(raw)
}

// ParsePolicyJSON parses and strictly validates declarative files-policy.json bytes.
func ParsePolicyJSON(raw []byte) (PolicyConfig, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return PolicyConfig{}, errors.New("filespolicy: empty JSON policy")
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return PolicyConfig{}, fmt.Errorf("filespolicy: %w", err)
	}

	// Detect explicit allowed_modes presence per profile so explicit [] is preserved.
	var probe struct {
		SessionProfiles map[string]map[string]json.RawMessage `json:"session_profiles"`
	}
	_ = json.Unmarshal(raw, &probe)

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var cfg PolicyConfig
	if err := dec.Decode(&cfg); err != nil {
		return PolicyConfig{}, fmt.Errorf("filespolicy: decode JSON: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return PolicyConfig{}, errors.New("filespolicy: trailing data after JSON object")
	}

	if cfg.MaxTokenTTLSeconds < 0 || cfg.MaxTokenTTLSeconds > MaxTokenTTLSeconds {
		return PolicyConfig{}, fmt.Errorf("filespolicy: max_token_ttl_seconds must be between 0 and %d", MaxTokenTTLSeconds)
	}
	if cfg.MaxTokenTTLSeconds > 0 && cfg.MaxTokenTTLSeconds < MinTokenTTLSeconds {
		return PolicyConfig{}, fmt.Errorf("filespolicy: max_token_ttl_seconds must be >= %d", MinTokenTTLSeconds)
	}
	maxTTL := cfg.MaxTokenTTLSeconds
	if maxTTL == 0 {
		maxTTL = MaxTokenTTLSeconds
	}

	if cfg.SessionProfiles == nil {
		cfg.SessionProfiles = make(map[string]SessionProfile)
	}
	normProfiles := make(map[string]SessionProfile, len(cfg.SessionProfiles))
	for name, prof := range cfg.SessionProfiles {
		if rawFields, ok := probe.SessionProfiles[name]; ok {
			if _, hasModes := rawFields["allowed_modes"]; hasModes {
				prof.modesSet = true
			}
		}
		if err := prof.NormalizeAndValidate(name, maxTTL); err != nil {
			return PolicyConfig{}, err
		}
		normProfiles[prof.Name] = prof
	}
	cfg.SessionProfiles = normProfiles

	if cfg.Spaces == nil {
		cfg.Spaces = make(map[string]SpaceACLRule)
	}
	normSpaces := make(map[string]SpaceACLRule, len(cfg.Spaces))
	for spaceID, rule := range cfg.Spaces {
		if err := rule.NormalizeAndValidate(spaceID); err != nil {
			return PolicyConfig{}, err
		}
		normSpaces[rule.Space] = rule
	}
	cfg.Spaces = normSpaces

	return cfg, nil
}

// DefaultSessionProfiles returns deployment-agnostic baseline interactive
// session profiles matching workbench/src/workbench/session_profiles.py.
func DefaultSessionProfiles() map[string]SessionProfile {
	trueVal := func() *bool { b := true; return &b }
	standardScopes := []string{"git:read", "git:push", "mcp:org-context"}
	researchScopes := []string{"git:read", "mcp:org-context"}
	readonlyScopes := []string{"git:read"}

	profiles := map[string]SessionProfile{
		"standard": {
			Name:                    "standard",
			WorkClass:               workclass.PresetAutonomousFeature,
			AllowedSchemes:          []string{FilesScheme, GitScheme, ScratchScheme},
			AllowedModes:            []string{ModeReadOnly, ModeReadWrite},
			AllowFilesBindings:      trueVal(),
			AllowNested:             false,
			DefaultNested:           false,
			AutoAllowWorkspaceTools: trueVal(),
			AutoAllowPaths:          []string{DefaultMountPath},
			AllowedExternalScopes:   standardScopes,
			GroupExternalScopes: map[string][]string{
				"eng":            standardScopes,
				"developers":     standardScopes,
				"approvers":      standardScopes,
				"plan-approvers": standardScopes,
			},
			MaxWorkspaceMB:     DefaultMaxWorkspaceMB,
			IdleTimeoutSeconds: DefaultIdleTimeoutSeconds,
			TokenTTLSeconds:    DefaultTokenTTLSeconds,
			modesSet:           true,
		},
		"nested": {
			Name:                    "nested",
			WorkClass:               workclass.PresetAutonomousFeature,
			AllowedSchemes:          []string{FilesScheme, GitScheme, ScratchScheme, LocalScheme},
			AllowedModes:            []string{ModeReadOnly, ModeReadWrite},
			AllowFilesBindings:      trueVal(),
			AllowNested:             true,
			DefaultNested:           true,
			AutoAllowWorkspaceTools: trueVal(),
			AutoAllowPaths:          []string{DefaultMountPath},
			AllowedExternalScopes:   standardScopes,
			GroupExternalScopes: map[string][]string{
				"eng":            standardScopes,
				"developers":     standardScopes,
				"approvers":      standardScopes,
				"plan-approvers": standardScopes,
			},
			MaxWorkspaceMB:     DefaultMaxWorkspaceMB,
			IdleTimeoutSeconds: DefaultIdleTimeoutSeconds,
			TokenTTLSeconds:    DefaultTokenTTLSeconds,
			modesSet:           true,
		},
		"research": {
			Name:                    "research",
			WorkClass:               workclass.PresetResearchSpike,
			AllowedSchemes:          []string{FilesScheme, GitScheme, ScratchScheme},
			AllowedModes:            []string{ModeReadOnly, ModeReadWrite},
			AllowFilesBindings:      trueVal(),
			AllowNested:             false,
			DefaultNested:           false,
			AutoAllowWorkspaceTools: trueVal(),
			AutoAllowPaths:          []string{DefaultMountPath},
			AllowedExternalScopes:   researchScopes,
			GroupExternalScopes: map[string][]string{
				"eng":            researchScopes,
				"research":       researchScopes,
				"approvers":      researchScopes,
				"plan-approvers": researchScopes,
			},
			MaxWorkspaceMB:     DefaultMaxWorkspaceMB,
			IdleTimeoutSeconds: DefaultIdleTimeoutSeconds,
			TokenTTLSeconds:    DefaultTokenTTLSeconds,
			modesSet:           true,
		},
		"readonly": {
			Name:                    "readonly",
			WorkClass:               workclass.PresetOpsTriage,
			AllowedSchemes:          []string{FilesScheme, GitScheme, ScratchScheme},
			AllowedModes:            []string{ModeReadOnly},
			AllowFilesBindings:      trueVal(),
			AllowNested:             false,
			DefaultNested:           false,
			AutoAllowWorkspaceTools: trueVal(),
			AutoAllowPaths:          []string{DefaultMountPath},
			AllowedExternalScopes:   readonlyScopes,
			GroupExternalScopes: map[string][]string{
				"eng":            readonlyScopes,
				"approvers":      readonlyScopes,
				"plan-approvers": readonlyScopes,
			},
			MaxWorkspaceMB:     DefaultMaxWorkspaceMB,
			IdleTimeoutSeconds: DefaultIdleTimeoutSeconds,
			TokenTTLSeconds:    DefaultTokenTTLSeconds,
			modesSet:           true,
		},
	}
	return maps.Clone(profiles)
}

func normalizePrincipalList(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(in))
	for _, raw := range in {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		p, err := NormalizePrincipal(raw)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out, nil
}

func normalizeGroupList(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(in))
	for _, raw := range in {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		g, err := validateGroup(raw)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(out, g) {
			out = append(out, g)
		}
	}
	return out, nil
}

func rejectDuplicateJSONKeys(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	return walkJSONForDuplicates(dec)
}

func walkJSONForDuplicates(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for dec.More() {
			kTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := kTok.(string)
			if !ok {
				return errors.New("expected string key in JSON object")
			}
			if _, dup := seen[key]; dup {
				return fmt.Errorf("duplicate JSON key %q", key)
			}
			seen[key] = struct{}{}
			if err := walkJSONForDuplicates(dec); err != nil {
				return err
			}
		}
		_, err := dec.Token() // consume '}'
		return err
	case '[':
		for dec.More() {
			if err := walkJSONForDuplicates(dec); err != nil {
				return err
			}
		}
		_, err := dec.Token() // consume ']'
		return err
	default:
		return nil
	}
}
