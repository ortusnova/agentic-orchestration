package filespolicy

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	grantTokenVersion = "fg1"
	grantTokenDomain  = "ao-files-capability-grant:v1:" // #nosec G101 -- HMAC domain separation prefix, not a credential
)

// EngineConfig configures a [Engine].
type EngineConfig struct {
	Policy        PolicyConfig
	Catalog       *workclass.Catalog
	SigningSecret string
	Clock         func() time.Time
}

// Engine enforces declarative files-policy.json Space ACLs, workclasses.json x
// IdP group session profile intersection, multi-scheme workspace bindings, and
// HMAC-SHA256 signed WebDAV capability grants fail-closed.
type Engine struct {
	policy     PolicyConfig
	catalog    *workclass.Catalog
	signingKey []byte
	clock      func() time.Time
}

// NewEngine validates cfg and initializes a fail-closed [Engine].
func NewEngine(cfg EngineConfig) (*Engine, error) {
	secret := strings.TrimSpace(cfg.SigningSecret)
	if secret == "" {
		resolved, err := cfg.Policy.ResolveSigningSecret()
		if err != nil {
			return nil, err
		}
		secret = resolved
	}
	if secret == "" {
		return nil, errors.New("filespolicy: signing secret is required to mint and verify capability grants")
	}

	catalog := cfg.Catalog
	if catalog == nil {
		var err error
		catalog, err = workclass.LoadPresets()
		if err != nil {
			return nil, fmt.Errorf("filespolicy: load default workclass presets: %w", err)
		}
	}

	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	// Defensive copy and validation of policy maps so callers cannot mutate engine state.
	maxTTL := cfg.Policy.MaxTokenTTLSeconds
	if maxTTL == 0 {
		maxTTL = MaxTokenTTLSeconds
	}
	if maxTTL < MinTokenTTLSeconds || maxTTL > MaxTokenTTLSeconds {
		return nil, fmt.Errorf("filespolicy: max_token_ttl_seconds must be between %d and %d", MinTokenTTLSeconds, MaxTokenTTLSeconds)
	}

	profiles := make(map[string]SessionProfile, len(cfg.Policy.SessionProfiles))
	for name, prof := range cfg.Policy.SessionProfiles {
		if err := prof.NormalizeAndValidate(name, maxTTL); err != nil {
			return nil, err
		}
		profiles[prof.Name] = prof
	}
	spaces := make(map[string]SpaceACLRule, len(cfg.Policy.Spaces))
	for spaceID, rule := range cfg.Policy.Spaces {
		if err := rule.NormalizeAndValidate(spaceID); err != nil {
			return nil, err
		}
		spaces[rule.Space] = rule
	}

	return &Engine{
		policy: PolicyConfig{
			SessionProfiles:    profiles,
			Spaces:             spaces,
			MaxTokenTTLSeconds: maxTTL,
		},
		catalog:    catalog,
		signingKey: []byte(secret),
		clock:      clk,
	}, nil
}

// Policy returns a shallow snapshot of the active policy configuration (without
// signing secrets).
func (e *Engine) Policy() PolicyConfig {
	if e == nil {
		return PolicyConfig{}
	}
	return PolicyConfig{
		SessionProfiles:    e.policy.SessionProfiles,
		Spaces:             e.policy.Spaces,
		MaxTokenTTLSeconds: e.policy.MaxTokenTTLSeconds,
	}
}

// ResolvedSessionProfile is the intersection of one declarative SessionProfile,
// its backing workclasses.json WorkClass, and the caller's IdP/Authentik groups.
type ResolvedSessionProfile struct {
	Name                    string   `json:"name"`
	WorkClass               string   `json:"workclass,omitempty"`
	AllowedGroups           []string `json:"allowed_groups"`
	AllowedSchemes          []string `json:"allowed_schemes"`
	AllowedModes            []string `json:"allowed_modes"`
	AllowFilesBindings      bool     `json:"allow_files_bindings"`
	AllowNested             bool     `json:"allow_nested"`
	DefaultNested           bool     `json:"default_nested"`
	AutoAllowWorkspaceTools bool     `json:"auto_allow_workspace_tools"`
	AutoAllowPaths          []string `json:"auto_allow_paths"`
	ProtectedPaths          []string `json:"protected_paths"`
	AllowedRepos            []string `json:"allowed_repos,omitempty"`
	AllowedModels           []string `json:"allowed_models,omitempty"`
	ExternalScopes          []string `json:"external_scopes"`
	MaxWorkspaceMB          int      `json:"max_workspace_mb"`
	MaxBindings             int      `json:"max_bindings"`
	IdleTimeoutSeconds      int      `json:"idle_timeout_seconds"`
	TokenTTLSeconds         int      `json:"token_ttl_seconds"`
	MaxUSD                  float64  `json:"max_usd,omitempty"`
	MaxWallClock            string   `json:"max_wall_clock,omitempty"`
}

// ResolveSessionProfiles computes the intersection of default deployment-agnostic
// session profiles with workclasses.json and userGroups.
func ResolveSessionProfiles(catalog *workclass.Catalog, userGroups []string) []ResolvedSessionProfile {
	return ResolveSessionProfilesWithPolicy(catalog, DefaultSessionProfiles(), userGroups)
}

// ResolveSessionProfiles computes the intersection of the engine's configured
// session profiles (falling back to DefaultSessionProfiles when none are
// configured) with catalog (defaulting to the engine's catalog) and userGroups.
func (e *Engine) ResolveSessionProfiles(catalog *workclass.Catalog, userGroups []string) []ResolvedSessionProfile {
	cat := catalog
	if cat == nil && e != nil {
		cat = e.catalog
	}
	var profiles map[string]SessionProfile
	if e != nil && len(e.policy.SessionProfiles) > 0 {
		profiles = e.policy.SessionProfiles
	} else {
		profiles = DefaultSessionProfiles()
	}
	return ResolveSessionProfilesWithPolicy(cat, profiles, userGroups)
}

// ResolveSessionProfilesWithPolicy computes the deterministic sorted list of
// session profiles entitled to userGroups, intersecting each profile with its
// backing workclasses.json WorkClass and IdP group external-scope grants.
func ResolveSessionProfilesWithPolicy(catalog *workclass.Catalog, profiles map[string]SessionProfile, userGroups []string) []ResolvedSessionProfile {
	cat := catalog
	if cat == nil {
		cat, _ = workclass.LoadPresets()
	}
	cleanGroups := cleanUniqueStrings(userGroups)

	names := make([]string, 0, len(profiles))
	for name := range profiles {
		names = append(names, name)
	}
	slices.Sort(names)

	resolved := make([]ResolvedSessionProfile, 0, len(names))
	for _, name := range names {
		prof := profiles[name]
		reqGroups := prof.EffectiveRequiredGroups()
		if len(reqGroups) > 0 && !intersects(cleanGroups, reqGroups) {
			continue
		}

		var wc workclass.WorkClass
		var hasWC bool
		if prof.WorkClass != "" {
			if cat == nil {
				continue
			}
			wc, hasWC = cat.Get(prof.WorkClass)
			if !hasWC {
				// Fail closed: omit profile referencing unknown workclass.
				continue
			}
		}

		protected := workclass.MandatoryProtectedPaths()
		if hasWC {
			protected = append(protected, wc.Scope.ProtectedPaths...)
		}
		protected = append(protected, prof.ProtectedPaths...)
		protected = uniqueSorted(protected)

		extScopes := intersectExternalScopes(prof, cleanGroups, false)

		schemes := slices.Clone(prof.AllowedSchemes)
		slices.Sort(schemes)
		modes := slices.Clone(prof.AllowedModes)
		slices.Sort(modes)

		entry := ResolvedSessionProfile{
			Name:                    prof.Name,
			WorkClass:               prof.WorkClass,
			AllowedGroups:           nonNilSlice(reqGroups),
			AllowedSchemes:          nonNilSlice(schemes),
			AllowedModes:            nonNilSlice(modes),
			AllowFilesBindings:      prof.FilesBindingsAllowed(),
			AllowNested:             prof.AllowNested,
			DefaultNested:           prof.DefaultNested,
			AutoAllowWorkspaceTools: prof.WorkspaceToolsAutoAllowed(),
			AutoAllowPaths:          nonNilSlice(slices.Clone(prof.AutoAllowPaths)),
			ProtectedPaths:          nonNilSlice(protected),
			AllowedModels:           slices.Clone(prof.AllowedModels),
			ExternalScopes:          nonNilSlice(extScopes),
			MaxWorkspaceMB:          prof.MaxWorkspaceMB,
			MaxBindings:             prof.EffectiveMaxBindings(),
			IdleTimeoutSeconds:      prof.IdleTimeoutSeconds,
			TokenTTLSeconds:         prof.TokenTTLSeconds,
		}
		if hasWC {
			entry.AllowedRepos = slices.Clone(wc.Scope.Repos)
			entry.MaxUSD = wc.Budget.MaxUSD
			if d := wc.Budget.MaxWallClock.Duration(); d > 0 {
				entry.MaxWallClock = d.String()
			}
		}
		resolved = append(resolved, entry)
	}
	return resolved
}

// BindingRequest is a caller-requested workspace binding prior to fail-closed validation.
type BindingRequest struct {
	URI            string `json:"uri"`
	Mode           string `json:"mode,omitempty"`
	MountPath      string `json:"mount_path,omitempty"`
	MaxWorkspaceMB *int   `json:"max_workspace_mb,omitempty"`
}

// ValidatedBinding is a canonicalized and policy-authorized workspace binding.
// The JSON field set for files:// bindings matches workbench/src/workbench/files_policy.py
// and worker-daemon/internal/workspace/files_provider.go.
type ValidatedBinding struct {
	Scheme         string `json:"scheme,omitempty"`
	URI            string `json:"uri"`
	Space          string `json:"space"`
	Subpath        string `json:"subpath"`
	Mode           string `json:"mode"`
	MountPath      string `json:"mount_path"`
	MaxWorkspaceMB int    `json:"max_workspace_mb"`
}

// ValidateBindingsRequest describes a binding validation request.
type ValidateBindingsRequest struct {
	Caller          Caller
	Profile         string
	WorkspaceURI    string
	Bindings        []BindingRequest
	Nested          *bool
	RequestedScopes []string
	Model           string
	// FilesOnly enforces strict files://-only validation and omits "scheme" from
	// ValidatedBinding JSON (matching POST /api/v1/sessions/validate-bindings).
	FilesOnly bool
}

// ValidateBindingsResult is the structured result of ValidateBindings.
type ValidateBindingsResult struct {
	Valid                   bool               `json:"valid"`
	Profile                 string             `json:"profile"`
	WorkClass               string             `json:"workclass,omitempty"`
	Principal               string             `json:"principal"`
	Groups                  []string           `json:"groups"`
	Bindings                []ValidatedBinding `json:"bindings"`
	ProtectedPaths          []string           `json:"protected_paths,omitempty"`
	ExternalScopes          []string           `json:"external_scopes,omitempty"`
	AutoAllowWorkspaceTools bool               `json:"-"`
	AutoAllowPaths          []string           `json:"-"`
	Backend                 string             `json:"backend,omitempty"`
	Nested                  bool               `json:"nested,omitempty"`
	TokenTTLSeconds         int                `json:"-"`
}

// ValidateBindings validates requested files://, git://, and scratch:// bindings
// fail-closed against files-policy.json Space ACLs, principal IdP groups, and
// pkg/workclass protected paths and repo scopes.
func (e *Engine) ValidateBindings(req ValidateBindingsRequest) (*ValidateBindingsResult, error) {
	if e == nil {
		return nil, newPolicyError(403, "files_policy_unconfigured", "files:// workspace policy is not configured")
	}

	principal, username, callerGroups, err := normalizeCaller(req.Caller)
	if err != nil {
		return nil, err
	}

	profileName := strings.TrimSpace(req.Profile)
	profile, ok := e.policy.SessionProfiles[profileName]
	if !ok {
		return nil, newPolicyError(403, "unknown_session_profile", fmt.Sprintf("session profile %q is not configured", profileName))
	}

	reqGroups := profile.EffectiveRequiredGroups()
	if len(reqGroups) > 0 && !intersects(callerGroups, reqGroups) {
		return nil, newPolicyError(403, "profile_group_denied", fmt.Sprintf("caller lacks required IdP group for session profile %q", profile.Name))
	}

	var wc workclass.WorkClass
	var hasWC bool
	if profile.WorkClass != "" {
		wc, hasWC = e.catalog.Get(profile.WorkClass)
		if !hasWC {
			return nil, newPolicyError(403, "unknown_workclass", fmt.Sprintf("workclass %q referenced by profile %q is not defined", profile.WorkClass, profile.Name))
		}
	}

	effectiveNested := profile.DefaultNested
	if req.Nested != nil {
		effectiveNested = *req.Nested
	}
	if effectiveNested && !profile.AllowNested {
		return nil, newPolicyError(403, "nested_forbidden", fmt.Sprintf("profile %q does not permit nested=true sandboxes", profile.Name))
	}

	if model := strings.TrimSpace(req.Model); model != "" && len(profile.AllowedModels) > 0 && !slices.Contains(profile.AllowedModels, model) {
		return nil, newPolicyError(403, "model_forbidden", fmt.Sprintf("model %q is not permitted by profile %q", model, profile.Name))
	}

	protectedPaths := workclass.MandatoryProtectedPaths()
	if hasWC {
		protectedPaths = append(protectedPaths, wc.Scope.ProtectedPaths...)
	}
	protectedPaths = append(protectedPaths, profile.ProtectedPaths...)
	protectedPaths = uniqueSorted(protectedPaths)

	allowLocalApproverInherit := len(callerGroups) == 0 && req.Caller.IsApprover && (req.Caller.AuthMode == "local" || req.Caller.AuthMode == "token")
	effectiveScopes := intersectExternalScopes(profile, callerGroups, allowLocalApproverInherit)

	for _, rawScope := range req.RequestedScopes {
		s := strings.TrimSpace(rawScope)
		if s == "" {
			continue
		}
		if !scopeRe.MatchString(s) {
			return nil, newPolicyError(400, "invalid_scope", fmt.Sprintf("invalid scope %q", s))
		}
		if !slices.Contains(effectiveScopes, s) {
			return nil, newPolicyError(403, "external_scope_denied", fmt.Sprintf("external scope %q is not permitted for %s under profile %q", s, principal, profile.Name))
		}
	}

	rawBindings := slices.Clone(req.Bindings)
	if len(rawBindings) == 0 && strings.TrimSpace(req.WorkspaceURI) != "" {
		defMode := ModeReadOnly
		if slices.Contains(profile.AllowedModes, ModeReadWrite) {
			defMode = ModeReadWrite
		}
		rawBindings = []BindingRequest{{
			URI:       strings.TrimSpace(req.WorkspaceURI),
			Mode:      defMode,
			MountPath: DefaultMountPath,
		}}
	}

	backend := "gvisor"
	if effectiveNested {
		backend = "smolvm"
	}

	if len(rawBindings) == 0 {
		return &ValidateBindingsResult{
			Valid:                   true,
			Profile:                 profile.Name,
			WorkClass:               profile.WorkClass,
			Principal:               principal,
			Groups:                  nonNilSlice(callerGroups),
			Bindings:                []ValidatedBinding{},
			ProtectedPaths:          protectedPaths,
			ExternalScopes:          effectiveScopes,
			AutoAllowWorkspaceTools: profile.WorkspaceToolsAutoAllowed(),
			AutoAllowPaths:          slices.Clone(profile.AutoAllowPaths),
			Backend:                 backend,
			Nested:                  effectiveNested,
			TokenTTLSeconds:         profile.TokenTTLSeconds,
		}, nil
	}

	if len(rawBindings) > profile.EffectiveMaxBindings() {
		return nil, newPolicyError(403, "too_many_bindings", fmt.Sprintf("requested %d bindings exceeds profile limit %d", len(rawBindings), profile.EffectiveMaxBindings()))
	}

	validated := make([]ValidatedBinding, 0, len(rawBindings))
	seenMounts := make(map[string]struct{}, len(rawBindings))

	for _, bReq := range rawBindings {
		var parsed ParsedWorkspaceURI
		if req.FilesOnly {
			if !profile.FilesBindingsAllowed() {
				return nil, newPolicyError(403, "files_binding_disallowed", fmt.Sprintf("session profile %q does not permit files:// bindings", profile.Name))
			}
			if len(profile.AllowedModes) == 0 {
				return nil, newPolicyError(403, "mode_not_permitted", fmt.Sprintf("session profile %q permits no files:// access modes", profile.Name))
			}
			pf, ferr := ParseFilesURI(bReq.URI)
			if ferr != nil {
				return nil, ferr
			}
			parsed = ParsedWorkspaceURI{
				Scheme:       FilesScheme,
				CanonicalURI: pf.CanonicalURI(),
				Space:        pf.Space,
				Subpath:      pf.Subpath,
			}
		} else {
			var perr error
			parsed, perr = ValidateWorkspaceURI(bReq.URI)
			if perr != nil {
				return nil, perr
			}
			if !slices.Contains(profile.AllowedSchemes, parsed.Scheme) {
				return nil, newPolicyError(403, "scheme_not_allowed", fmt.Sprintf("workspace scheme %q is not permitted by profile %q", parsed.Scheme, profile.Name))
			}
		}

		mode := strings.ToLower(strings.TrimSpace(bReq.Mode))
		if mode == "" {
			if req.FilesOnly {
				mode = ModeReadOnly
			} else if slices.Contains(profile.AllowedModes, ModeReadWrite) {
				mode = ModeReadWrite
			} else {
				mode = ModeReadOnly
			}
		}
		if mode != ModeReadOnly && mode != ModeReadWrite {
			return nil, newPolicyError(400, "invalid_mode", fmt.Sprintf("binding mode %q must be 'ro' or 'rw'", bReq.Mode))
		}
		if !slices.Contains(profile.AllowedModes, mode) {
			return nil, newPolicyError(403, "mode_not_permitted", fmt.Sprintf("session profile %q forbids mode %q on %s", profile.Name, mode, parsed.CanonicalURI))
		}

		mountPath, merr := ValidateMountPath(bReq.MountPath)
		if merr != nil {
			return nil, merr
		}
		if _, dup := seenMounts[mountPath]; dup {
			return nil, newPolicyError(400, "duplicate_mount_path", fmt.Sprintf("duplicate mount_path %q", mountPath))
		}
		seenMounts[mountPath] = struct{}{}

		effMaxMB := profile.MaxWorkspaceMB
		if bReq.MaxWorkspaceMB != nil {
			reqMB := *bReq.MaxWorkspaceMB
			if reqMB <= 0 {
				return nil, newPolicyError(400, "invalid_workspace_limit", "max_workspace_mb must be a positive integer")
			}
			if reqMB > profile.MaxWorkspaceMB || reqMB > HardMaxWorkspaceMB {
				return nil, newPolicyError(403, "workspace_limit_exceeded", fmt.Sprintf("requested max_workspace_mb=%d exceeds profile cap %d", reqMB, profile.MaxWorkspaceMB))
			}
			effMaxMB = reqMB
		}

		switch parsed.Scheme {
		case FilesScheme:
			if !profile.FilesBindingsAllowed() {
				return nil, newPolicyError(403, "files_binding_disallowed", fmt.Sprintf("session profile %q does not permit files:// bindings", profile.Name))
			}
			if len(profile.AllowedModes) == 0 {
				return nil, newPolicyError(403, "mode_not_permitted", fmt.Sprintf("session profile %q permits no files:// access modes", profile.Name))
			}
			if len(profile.AllowedSpaces) > 0 {
				spaceAllowed := false
				for _, allowed := range profile.AllowedSpaces {
					target := allowed
					if target == "$self" {
						target = username
					}
					if parsed.Space == target {
						spaceAllowed = true
						break
					}
				}
				if !spaceAllowed {
					return nil, newPolicyError(403, "profile_space_denied", fmt.Sprintf("space %q is not permitted by session profile %q", parsed.Space, profile.Name))
				}
			}
			if !subpathWithinPrefixes(parsed.Subpath, profile.AllowedSubpaths) {
				return nil, newPolicyError(403, "profile_subpath_denied", fmt.Sprintf("subpath %q is outside profile %q allowed_subpaths", parsed.Subpath, profile.Name))
			}

			// Fail-closed pkg/workclass protected_paths enforcement on bound subpaths.
			if parsed.Subpath != "" {
				if pat, _, matched, perr := workclass.MatchAnyProtectedPath(protectedPaths, parsed.Subpath); perr != nil || matched {
					return nil, newPolicyError(403, "protected_path_denied", fmt.Sprintf("subpath %q matches protected_paths rule %q", parsed.Subpath, pat))
				}
			}

			// Fail-closed OpenCloud Space ACL enforcement by IdP user & groups.
			spaceRule, hasSpace := e.policy.Spaces[parsed.Space]
			if !hasSpace {
				return nil, newPolicyError(403, "space_acl_denied", fmt.Sprintf("space %q has no configured ACL entitlement", parsed.Space))
			}
			if !spaceRule.Permits(principal, callerGroups, mode, parsed.Subpath) {
				return nil, newPolicyError(403, "space_acl_denied", fmt.Sprintf("principal %q is not authorized for %q access to %s", principal, mode, parsed.CanonicalURI))
			}

		case GitScheme:
			if hasWC && len(wc.Scope.Repos) > 0 && !workclass.RepoAllowed(parsed.RepoSlug, wc.Scope.Repos) {
				return nil, newPolicyError(403, "repo_not_allowed", fmt.Sprintf("repository %q is outside workclass %q repo scope", parsed.RepoSlug, wc.ID))
			}

		case ScratchScheme:
			// Already structurally validated by ValidateWorkspaceURI.

		case LocalScheme:
			if !effectiveNested {
				return nil, newPolicyError(403, "local_cow_requires_nested", "local:// Tier 2 CoW bindings require a nested smolvm sandbox profile")
			}
		}

		vb := ValidatedBinding{
			URI:            parsed.CanonicalURI,
			Space:          parsed.Space,
			Subpath:        parsed.Subpath,
			Mode:           mode,
			MountPath:      mountPath,
			MaxWorkspaceMB: effMaxMB,
		}
		if !req.FilesOnly {
			vb.Scheme = parsed.Scheme
		}
		validated = append(validated, vb)
	}

	return &ValidateBindingsResult{
		Valid:                   true,
		Profile:                 profile.Name,
		WorkClass:               profile.WorkClass,
		Principal:               principal,
		Groups:                  nonNilSlice(callerGroups),
		Bindings:                validated,
		ProtectedPaths:          protectedPaths,
		ExternalScopes:          effectiveScopes,
		AutoAllowWorkspaceTools: profile.WorkspaceToolsAutoAllowed(),
		AutoAllowPaths:          slices.Clone(profile.AutoAllowPaths),
		Backend:                 backend,
		Nested:                  effectiveNested,
		TokenTTLSeconds:         profile.TokenTTLSeconds,
	}, nil
}

// MintGrantRequest configures MintCapabilityGrant.
type MintGrantRequest struct {
	Caller          Caller
	Profile         string
	SessionID       string
	WorkspaceURI    string
	Bindings        []BindingRequest
	Nested          *bool
	RequestedScopes []string
	Model           string
	FilesOnly       bool
}

// CapabilityGrant is the signed, short-lived capability grant response returned
// by POST /api/v1/sessions/capability-grants. It never embeds storage secrets.
type CapabilityGrant struct {
	GrantID    string             `json:"grant_id"`
	SessionID  string             `json:"session_id"`
	Profile    string             `json:"profile"`
	Principal  string             `json:"principal"`
	Groups     []string           `json:"groups"`
	Bindings   []ValidatedBinding `json:"bindings"`
	IssuedAt   int64              `json:"issued_at"`
	ExpiresAt  int64              `json:"expires_at"`
	GrantToken string             `json:"grant_token"`
}

// CapabilityGrantClaims are the verified claims encoded inside an HMAC-SHA256
// signed capability grant token.
type CapabilityGrantClaims struct {
	GrantID                 string             `json:"grant_id"`
	SessionID               string             `json:"session_id"`
	Profile                 string             `json:"profile"`
	WorkClass               string             `json:"workclass,omitempty"`
	Principal               string             `json:"principal"`
	Groups                  []string           `json:"groups"`
	Bindings                []ValidatedBinding `json:"bindings"`
	AutoAllowWorkspaceTools *bool              `json:"auto_allow_workspace_tools,omitempty"`
	AutoAllowPaths          []string           `json:"auto_allow_paths,omitempty"`
	ProtectedPaths          []string           `json:"protected_paths,omitempty"`
	ExternalScopes          []string           `json:"external_scopes,omitempty"`
	Backend                 string             `json:"backend,omitempty"`
	Nested                  bool               `json:"nested,omitempty"`
	IssuedAt                int64              `json:"iat"`
	ExpiresAt               int64              `json:"exp"`
}

// MintCapabilityGrant validates all requested bindings fail-closed and mints an
// HMAC-SHA256 signed capability grant token.
func (e *Engine) MintCapabilityGrant(req MintGrantRequest) (*CapabilityGrant, error) {
	res, err := e.ValidateBindings(ValidateBindingsRequest{
		Caller:          req.Caller,
		Profile:         req.Profile,
		WorkspaceURI:    req.WorkspaceURI,
		Bindings:        req.Bindings,
		Nested:          req.Nested,
		RequestedScopes: req.RequestedScopes,
		Model:           req.Model,
		FilesOnly:       req.FilesOnly,
	})
	if err != nil {
		return nil, err
	}

	now := e.clock().UTC().Unix()
	ttl := res.TokenTTLSeconds
	if ttl < MinTokenTTLSeconds || ttl > MaxTokenTTLSeconds {
		ttl = DefaultTokenTTLSeconds
	}
	expiresAt := now + int64(ttl)

	grantID := "grant-" + randomHex(12)
	sessionID := strings.TrimSpace(req.SessionID)
	if sessionID == "" {
		sessionID = "sess-" + randomHex(8)
	}

	sortedGroups := slices.Clone(res.Groups)
	slices.Sort(sortedGroups)

	claims := CapabilityGrantClaims{
		GrantID:   grantID,
		SessionID: sessionID,
		Profile:   res.Profile,
		Principal: res.Principal,
		Groups:    nonNilSlice(sortedGroups),
		Bindings:  res.Bindings,
		IssuedAt:  now,
		ExpiresAt: expiresAt,
	}
	if !req.FilesOnly {
		autoAllow := res.AutoAllowWorkspaceTools
		claims.WorkClass = res.WorkClass
		claims.AutoAllowWorkspaceTools = &autoAllow
		claims.AutoAllowPaths = res.AutoAllowPaths
		claims.ProtectedPaths = res.ProtectedPaths
		claims.ExternalScopes = res.ExternalScopes
		claims.Backend = res.Backend
		claims.Nested = res.Nested
	}

	token, err := e.signClaims(claims)
	if err != nil {
		return nil, err
	}

	return &CapabilityGrant{
		GrantID:    grantID,
		SessionID:  sessionID,
		Profile:    res.Profile,
		Principal:  res.Principal,
		Groups:     nonNilSlice(sortedGroups),
		Bindings:   res.Bindings,
		IssuedAt:   now,
		ExpiresAt:  expiresAt,
		GrantToken: token,
	}, nil
}

// VerifyCapabilityGrant verifies the HMAC-SHA256 signature, structure, and
// expiration of a capability grant token fail-closed.
func (e *Engine) VerifyCapabilityGrant(token string) (*CapabilityGrantClaims, error) {
	if e == nil || len(e.signingKey) == 0 {
		return nil, newPolicyError(401, "invalid_capability_token", "capability grant verification unavailable")
	}
	trimmed := strings.TrimSpace(token)
	if trimmed == "" {
		return nil, newPolicyError(401, "invalid_capability_token", "capability grant token is required")
	}
	parts := strings.Split(trimmed, ".")
	if len(parts) != 3 || parts[0] != grantTokenVersion || parts[1] == "" || parts[2] == "" {
		return nil, newPolicyError(401, "invalid_capability_token", "malformed capability grant token")
	}

	gotMAC, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(gotMAC) != sha256.Size {
		return nil, newPolicyError(401, "invalid_capability_token", "invalid capability grant signature encoding")
	}
	expectedMAC := computeGrantMAC(e.signingKey, parts[1])
	if !hmac.Equal(gotMAC, expectedMAC) {
		return nil, newPolicyError(401, "invalid_capability_token", "invalid capability grant signature")
	}

	payloadJSON, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, newPolicyError(401, "invalid_capability_token", "invalid capability grant payload encoding")
	}
	var claims CapabilityGrantClaims
	if err := json.Unmarshal(payloadJSON, &claims); err != nil {
		return nil, newPolicyError(401, "invalid_capability_token", "malformed capability grant claims")
	}

	if claims.GrantID == "" || claims.Principal == "" || claims.Profile == "" {
		return nil, newPolicyError(401, "invalid_capability_token", "capability grant missing required claims")
	}
	if claims.IssuedAt <= 0 || claims.ExpiresAt <= claims.IssuedAt {
		return nil, newPolicyError(401, "invalid_capability_token", "invalid capability grant timestamps")
	}
	if claims.ExpiresAt-claims.IssuedAt > MaxTokenTTLSeconds {
		return nil, newPolicyError(401, "invalid_capability_token", "capability grant TTL exceeds hard cap")
	}
	now := e.clock().UTC().Unix()
	if now > claims.ExpiresAt {
		return nil, newPolicyError(401, "capability_token_expired", "capability grant token has expired")
	}
	return &claims, nil
}

func (e *Engine) signClaims(claims CapabilityGrantClaims) (string, error) {
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("filespolicy: marshal capability claims: %w", err)
	}
	payloadB64 := base64.RawURLEncoding.EncodeToString(payload)
	mac := computeGrantMAC(e.signingKey, payloadB64)
	macB64 := base64.RawURLEncoding.EncodeToString(mac)
	return grantTokenVersion + "." + payloadB64 + "." + macB64, nil
}

func computeGrantMAC(key []byte, payloadB64 string) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write([]byte(grantTokenDomain))
	_, _ = h.Write([]byte(payloadB64))
	return h.Sum(nil)
}

// ExplicitGrant represents a time-bounded runtime override granted by an operator
// for a specific external scope or path on an interactive session.
type ExplicitGrant struct {
	GrantKind string // "scope" or "path"
	Target    string
	ExpiresAt int64
	RevokedAt *int64
}

// EvaluateCapabilityAction evaluates a tool/path/external-scope request against
// verified CapabilityGrantClaims and active explicit grants fail-closed.
func EvaluateCapabilityAction(
	claims *CapabilityGrantClaims,
	tool, targetPath, externalScope string,
	explicitGrants []ExplicitGrant,
	now time.Time,
) (bool, string) {
	if claims == nil {
		return false, "missing capability grant claims"
	}
	checkNow := now.UTC().Unix()

	activeScopeGrants := make(map[string]struct{})
	var activePathGrants []string
	for _, eg := range explicitGrants {
		if eg.RevokedAt != nil {
			continue
		}
		if eg.ExpiresAt <= checkNow {
			continue
		}
		target := strings.TrimSpace(eg.Target)
		if target == "" {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(eg.GrantKind)) {
		case "scope":
			activeScopeGrants[target] = struct{}{}
		case "path":
			activePathGrants = append(activePathGrants, target)
		}
	}

	// 1. External scope check (fail-closed).
	cleanScope := strings.TrimSpace(externalScope)
	if cleanScope != "" {
		_, explicitlyGranted := activeScopeGrants[cleanScope]
		if !slices.Contains(claims.ExternalScopes, cleanScope) && !explicitlyGranted {
			return false, fmt.Sprintf("external scope %q is not approved for this session", cleanScope)
		}
	}

	autoAllow := true
	if claims.AutoAllowWorkspaceTools != nil {
		autoAllow = *claims.AutoAllowWorkspaceTools
	}
	autoPaths := claims.AutoAllowPaths
	if len(autoPaths) == 0 {
		autoPaths = []string{DefaultMountPath}
	}

	// 2. Path check (protected_paths fail-closed, /workspace auto-allow).
	if trimmedPath := strings.TrimSpace(targetPath); trimmedPath != "" {
		if hasControlOrBackslash(trimmedPath) || hasEncodedTraversal(trimmedPath) {
			return false, fmt.Sprintf("path %q failed canonical confinement", targetPath)
		}
		for seg := range strings.SplitSeq(trimmedPath, "/") {
			if seg == ".." {
				return false, fmt.Sprintf("path %q failed canonical confinement", targetPath)
			}
		}
		normPath := path.Clean(trimmedPath)
		if normPath == "" || normPath == ".." || strings.HasPrefix(normPath, "../") {
			return false, fmt.Sprintf("path %q failed canonical confinement", targetPath)
		}

		relForGlob := strings.TrimPrefix(normPath, "/")
		for _, root := range autoPaths {
			cleanRoot := strings.TrimRight(root, "/")
			if normPath == cleanRoot {
				relForGlob = ""
				break
			}
			if rest, ok := strings.CutPrefix(normPath, cleanRoot+"/"); ok {
				relForGlob = rest
				break
			}
		}

		protected := workclass.MandatoryProtectedPaths()
		protected = append(protected, claims.ProtectedPaths...)
		protected = uniqueSorted(protected)

		if relForGlob != "" {
			if pat, _, matched, err := workclass.MatchAnyProtectedPath(protected, relForGlob); err != nil || matched {
				if !pathExplicitlyGranted(normPath, relForGlob, activePathGrants) {
					return false, fmt.Sprintf("path %q matches protected_paths rule %q", normPath, pat)
				}
			}
		}

		inWorkspace := false
		for _, ap := range autoPaths {
			cleanAP := strings.TrimRight(ap, "/")
			if normPath == cleanAP || strings.HasPrefix(normPath, cleanAP+"/") {
				inWorkspace = true
				break
			}
		}
		if !inWorkspace && !pathExplicitlyGranted(normPath, relForGlob, activePathGrants) {
			return false, fmt.Sprintf("path %q is outside allowed workspace mount", normPath)
		}

		if autoAllow {
			if tool == "" {
				tool = "action"
			}
			return true, fmt.Sprintf("auto-allowed workspace tool %s on %s", tool, normPath)
		}
		return false, "auto_allow_workspace_tools is disabled for this profile"
	}

	if cleanScope != "" {
		return true, fmt.Sprintf("external scope %q approved", cleanScope)
	}
	if autoAllow {
		if tool == "" {
			tool = "action"
		}
		return true, fmt.Sprintf("auto-allowed workspace tool %s", tool)
	}
	return false, "action requires explicit approval"
}

func pathExplicitlyGranted(normPath, relForGlob string, grants []string) bool {
	for _, gp := range grants {
		if gp == normPath || (relForGlob != "" && gp == relForGlob) {
			return true
		}
		if relForGlob != "" {
			if ok, err := workclass.MatchGlob(gp, relForGlob); err == nil && ok {
				return true
			}
		}
	}
	return false
}

func normalizeCaller(c Caller) (principal, username string, groups []string, err error) {
	rawPrincipal := strings.TrimSpace(c.Principal)
	rawUser := strings.TrimSpace(c.Username)
	if rawPrincipal == "" && rawUser == "" {
		return "", "", nil, newPolicyError(401, "unauthenticated", "authenticated identity is required")
	}
	if rawPrincipal == "" {
		rawPrincipal = "user:" + rawUser
	}
	norm, nerr := NormalizePrincipal(rawPrincipal)
	if nerr != nil || norm == "" {
		return "", "", nil, newPolicyError(403, "missing_principal", "caller identity lacks a verified principal")
	}
	user := rawUser
	if user == "" {
		user = strings.TrimPrefix(norm, "user:")
	}
	return norm, user, cleanUniqueStrings(c.Groups), nil
}

func intersectExternalScopes(prof SessionProfile, userGroups []string, allowLocalApproverInherit bool) []string {
	if len(prof.AllowedExternalScopes) == 0 {
		return nil
	}
	if len(prof.GroupExternalScopes) == 0 {
		out := slices.Clone(prof.AllowedExternalScopes)
		slices.Sort(out)
		return out
	}
	granted := make(map[string]struct{})
	for _, g := range userGroups {
		for _, sc := range prof.GroupExternalScopes[g] {
			granted[sc] = struct{}{}
		}
	}
	if allowLocalApproverInherit {
		for _, sc := range prof.AllowedExternalScopes {
			granted[sc] = struct{}{}
		}
	}
	var out []string
	for _, sc := range prof.AllowedExternalScopes {
		if _, ok := granted[sc]; ok {
			out = append(out, sc)
		}
	}
	slices.Sort(out)
	return out
}

func cleanUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if trimmed := strings.TrimSpace(s); trimmed != "" && !slices.Contains(out, trimmed) {
			out = append(out, trimmed)
		}
	}
	return out
}

func uniqueSorted(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := slices.Clone(in)
	slices.Sort(out)
	return slices.Compact(out)
}

func intersects(a, b []string) bool {
	for _, item := range a {
		if slices.Contains(b, item) {
			return true
		}
	}
	return false
}

func nonNilSlice[T any](in []T) []T {
	if in == nil {
		return []T{}
	}
	return in
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		panic("filespolicy: crypto/rand failed: " + err.Error())
	}
	return hex.EncodeToString(b)
}
