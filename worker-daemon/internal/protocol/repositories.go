package protocol

import (
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
)

// Repository access modes for declarative multi-repo sandboxes.
const (
	// RepoAccessRead mounts and enforces read-only access to the repository.
	RepoAccessRead = "read"
	// RepoAccessWrite permits writes to the repository.
	RepoAccessWrite = "write"

	// DefaultSiblingReposDir is the default relative directory inside
	// /workspace where sibling repositories are seeded when mount is omitted.
	DefaultSiblingReposDir = ".repos"

	// GuestWorkspaceRoot is the canonical guest workspace mount point.
	GuestWorkspaceRoot = "/workspace"
)

var (
	repoIdentifierPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)
	repoEnvNamePattern    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

var reservedRepoEnvNames = map[string]struct{}{
	"PATH":                  {},
	"HOME":                  {},
	"USER":                  {},
	"SHELL":                 {},
	"LD_PRELOAD":            {},
	"LD_LIBRARY_PATH":       {},
	"LD_AUDIT":              {},
	"HTTPS_PROXY":           {},
	"HTTP_PROXY":            {},
	"NO_PROXY":              {},
	"ALL_PROXY":             {},
	"https_proxy":           {},
	"http_proxy":            {},
	"no_proxy":              {},
	"all_proxy":             {},
	"WORKER_MCP_URL":        {},
	"WORKER_LLM_URL":        {},
	"SORTIE_STEP_FILE":      {},
	"GIT_SSH_COMMAND":       {},
	"GIT_EXEC_PATH":         {},
	"GIT_CONFIG_PARAMETERS": {},
	"GIT_CONFIG_COUNT":      {},
}

// RunRepository declares one repository checkout in a multi-repo sandbox.
// The primary repository targets /workspace (mount "", ".", or "/workspace"
// with Primary true or explicit root mount); sibling repositories mount at
// /workspace/.repos/<name> or a validated relative path strictly inside
// /workspace. It never holds raw credentials.
type RunRepository struct {
	// Repo is the repository identifier ("owner/name").
	Repo string `json:"repo"`
	// Ref is an optional branch, tag, or commit ref to seed.
	Ref string `json:"ref,omitempty"`
	// Access is [RepoAccessRead] ("read") or [RepoAccessWrite] ("write").
	Access string `json:"access"`
	// Mount is the target path inside /workspace (for example "/workspace" or
	// "." for the primary repo, or ".repos/homelab" / "/workspace/.repos/homelab"
	// for a sibling). Omitted on a sibling defaults to ".repos/<name>".
	Mount string `json:"mount,omitempty"`
	// Env optionally names a sandbox environment variable (for example
	// "HOMELAB_DIR") bound to this repository's resolved guest mount path.
	Env string `json:"env,omitempty"`
	// EnvBindings optionally maps additional sandbox environment variable names
	// to this repository's mount path (value "" or ".") or a validated relative
	// subpath beneath it.
	EnvBindings map[string]string `json:"env_bindings,omitempty"`
	// SeedPath optionally overrides the bundles-flow path used to fetch this
	// repository's seed bundle.
	SeedPath string `json:"seed_path,omitempty"`
	// Primary explicitly marks this entry as the primary /workspace repository.
	Primary bool `json:"primary,omitempty"`
}

// Clone returns a deep copy of r.
func (r RunRepository) Clone() RunRepository {
	out := r
	if len(r.EnvBindings) > 0 {
		out.EnvBindings = maps.Clone(r.EnvBindings)
	}
	return out
}

// Equal reports whether r and other declare the exact same repository config.
func (r RunRepository) Equal(other RunRepository) bool {
	return r.Repo == other.Repo &&
		r.Ref == other.Ref &&
		r.Access == other.Access &&
		r.Mount == other.Mount &&
		r.Env == other.Env &&
		r.SeedPath == other.SeedPath &&
		r.Primary == other.Primary &&
		maps.Equal(r.EnvBindings, other.EnvBindings)
}

// ResolvedRepository is a validated [RunRepository] with normalized guest and
// workspace-relative mount paths and resolved environment bindings.
type ResolvedRepository struct {
	RunRepository
	// Name is the short repository name (the segment after "/" in owner/name).
	Name string
	// RelMount is "" for the primary /workspace repository, or the clean
	// relative path inside /workspace (e.g. ".repos/homelab") for a sibling.
	RelMount string
	// GuestPath is "/workspace" for primary or "/workspace/<RelMount>" for a sibling.
	GuestPath string
	// IsPrimary reports whether this entry targets /workspace itself.
	IsPrimary bool
	// ResolvedEnv maps validated environment variable names to guest paths.
	ResolvedEnv map[string]string
}

// ValidRepository reports whether repo is a safe "owner/name" identifier.
func ValidRepository(repo string) bool {
	if !repoIdentifierPattern.MatchString(repo) || strings.HasPrefix(repo, "-") {
		return false
	}
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || name == "" || owner == "." || owner == ".." || name == "." || name == ".." {
		return false
	}
	return true
}

func validRepoRef(ref string) bool {
	if ref == "" || strings.HasPrefix(ref, "-") || strings.HasPrefix(ref, "/") || strings.HasSuffix(ref, "/") ||
		strings.HasSuffix(ref, ".") || strings.HasSuffix(ref, ".lock") ||
		strings.Contains(ref, "..") || strings.Contains(ref, "//") || strings.Contains(ref, "@{") ||
		ref == "@" {
		return false
	}
	for _, r := range ref {
		if r <= 0x20 || r == 0x7f || strings.ContainsRune(`~^:?*[\`, r) {
			return false
		}
	}
	return true
}

func validRepoSeedPath(p string) bool {
	if p == "" || !strings.HasPrefix(p, "/") || strings.ContainsAny(p, "\\ \t\r\n") || strings.ContainsRune(p, 0) {
		return false
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == ".." {
			return false
		}
	}
	return true
}

func validRepoEnvName(name string) error {
	if !repoEnvNamePattern.MatchString(name) {
		return fmt.Errorf("invalid env variable name %q", name)
	}
	if _, reserved := reservedRepoEnvNames[name]; reserved {
		return fmt.Errorf("env variable %q is reserved and cannot be bound by repositories", name)
	}
	return nil
}

// ValidateWorkspaceMount validates a declared repository mount path, rejecting
// any traversal (".."), escape outside /workspace, backslash, NUL byte, colon,
// or reserved workspace control path (.git, .sandbox, .sortie).
func ValidateWorkspaceMount(rawMount string, primaryHint bool, defaultName string) (relMount, guestPath string, isPrimary bool, err error) {
	if strings.ContainsRune(rawMount, 0) || strings.ContainsAny(rawMount, "\r\n:\\") {
		return "", "", false, fmt.Errorf("mount %q contains forbidden characters", rawMount)
	}
	if strings.TrimSpace(rawMount) != rawMount {
		return "", "", false, fmt.Errorf("mount %q must not have leading or trailing whitespace", rawMount)
	}
	if rawMount == "" {
		if primaryHint {
			return "", GuestWorkspaceRoot, true, nil
		}
		if defaultName == "" || defaultName == "." || defaultName == ".." || strings.ContainsAny(defaultName, "/\\:") {
			return "", "", false, fmt.Errorf("cannot derive default mount from repository name %q", defaultName)
		}
		rel := DefaultSiblingReposDir + "/" + defaultName
		return rel, GuestWorkspaceRoot + "/" + rel, false, nil
	}

	// Reject any explicit ".." segment BEFORE cleaning so traversal escapes
	// such as ".repos/../../etc" or "/workspace/../etc" always fail closed.
	for seg := range strings.SplitSeq(rawMount, "/") {
		if seg == ".." {
			return "", "", false, fmt.Errorf("mount %q contains path traversal '..' escaping %s", rawMount, GuestWorkspaceRoot)
		}
	}

	rel := rawMount
	if strings.HasPrefix(rawMount, "/") {
		if rawMount == GuestWorkspaceRoot || rawMount == GuestWorkspaceRoot+"/" {
			return "", GuestWorkspaceRoot, true, nil
		}
		trimmed, ok := strings.CutPrefix(rawMount, GuestWorkspaceRoot+"/")
		if !ok {
			return "", "", false, fmt.Errorf("mount %q escapes %s", rawMount, GuestWorkspaceRoot)
		}
		rel = trimmed
	}

	clean := path.Clean(rel)
	if clean == "." {
		return "", GuestWorkspaceRoot, true, nil
	}
	if clean == "" || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
		return "", "", false, fmt.Errorf("mount %q escapes %s", rawMount, GuestWorkspaceRoot)
	}
	if clean == ".git" || strings.HasPrefix(clean, ".git/") || clean == ".sandbox" || strings.HasPrefix(clean, ".sandbox/") || clean == ".sortie" || strings.HasPrefix(clean, ".sortie/") {
		return "", "", false, fmt.Errorf("mount %q targets reserved workspace control path", rawMount)
	}
	if primaryHint {
		return "", "", false, fmt.Errorf("primary repository mount %q must target %s or '.'", rawMount, GuestWorkspaceRoot)
	}
	return clean, GuestWorkspaceRoot + "/" + clean, false, nil
}

// ValidateRepositories validates a declarative multi-repo slice. An empty slice
// is valid and preserves 100% single-repo backward compatibility.
func ValidateRepositories(repos []RunRepository) error {
	_, err := ResolveRepositories(repos)
	return err
}

// ResolveRepositories validates and normalizes repos into resolved mount paths
// and environment bindings, rejecting traversal escapes, duplicate or
// overlapping mounts, multiple primary checkouts, invalid access modes, and
// conflicting env bindings fail-closed.
func ResolveRepositories(repos []RunRepository) ([]ResolvedRepository, error) {
	if len(repos) == 0 {
		return nil, nil
	}
	out := make([]ResolvedRepository, 0, len(repos))
	primaryIdx := -1
	seenRepos := make(map[string]int, len(repos))
	seenMounts := make(map[string]int, len(repos))
	seenEnv := make(map[string]string)

	for i, r := range repos {
		if !ValidRepository(r.Repo) {
			return nil, fmt.Errorf("repositories[%d].repo: invalid repository %q (want owner/name)", i, r.Repo)
		}
		repoKey := strings.ToLower(r.Repo)
		if prev, dup := seenRepos[repoKey]; dup {
			return nil, fmt.Errorf("repositories[%d].repo: duplicate repository %q (already declared at index %d)", i, r.Repo, prev)
		}
		seenRepos[repoKey] = i
		if r.Ref != "" && !validRepoRef(r.Ref) {
			return nil, fmt.Errorf("repositories[%d].ref: invalid ref %q", i, r.Ref)
		}
		switch r.Access {
		case RepoAccessRead, RepoAccessWrite:
		default:
			return nil, fmt.Errorf("repositories[%d].access: invalid access %q (want %q or %q)", i, r.Access, RepoAccessRead, RepoAccessWrite)
		}
		if r.SeedPath != "" && !validRepoSeedPath(r.SeedPath) {
			return nil, fmt.Errorf("repositories[%d].seed_path: invalid seed path %q", i, r.SeedPath)
		}

		_, name, _ := strings.Cut(r.Repo, "/")
		relMount, guestPath, isPrimary, err := ValidateWorkspaceMount(r.Mount, r.Primary, name)
		if err != nil {
			return nil, fmt.Errorf("repositories[%d].mount: %w", i, err)
		}
		if isPrimary {
			if primaryIdx >= 0 {
				return nil, fmt.Errorf("repositories[%d]: multiple primary /workspace repositories declared (first at index %d)", i, primaryIdx)
			}
			primaryIdx = i
		} else {
			if prev, dup := seenMounts[relMount]; dup {
				return nil, fmt.Errorf("repositories[%d].mount: duplicate mount %q (already declared at index %d)", i, relMount, prev)
			}
			for existing, prevIdx := range seenMounts {
				if strings.HasPrefix(relMount, existing+"/") || strings.HasPrefix(existing, relMount+"/") {
					return nil, fmt.Errorf("repositories[%d].mount: %q overlaps mount %q at index %d", i, relMount, existing, prevIdx)
				}
			}
			seenMounts[relMount] = i
		}

		envMap := map[string]string{}
		bindEnv := func(k, target string) error {
			if err := validRepoEnvName(k); err != nil {
				return fmt.Errorf("repositories[%d]: %w", i, err)
			}
			if prev, exists := seenEnv[k]; exists && prev != target {
				return fmt.Errorf("repositories[%d]: conflicting env binding %q (%q vs %q)", i, k, prev, target)
			}
			seenEnv[k] = target
			envMap[k] = target
			return nil
		}
		if r.Env != "" {
			if err := bindEnv(r.Env, guestPath); err != nil {
				return nil, err
			}
		}
		for _, k := range slices.Sorted(maps.Keys(r.EnvBindings)) {
			sub := r.EnvBindings[k]
			target := guestPath
			if sub != "" && sub != "." {
				if strings.HasPrefix(sub, "/") || strings.ContainsRune(sub, 0) || strings.ContainsAny(sub, "\r\n:\\") {
					return nil, fmt.Errorf("repositories[%d].env_bindings[%q]: subpath %q must be a clean relative path", i, k, sub)
				}
				for seg := range strings.SplitSeq(sub, "/") {
					if seg == ".." {
						return nil, fmt.Errorf("repositories[%d].env_bindings[%q]: subpath %q escapes mount", i, k, sub)
					}
				}
				cleanSub := path.Clean(sub)
				if cleanSub == ".." || strings.HasPrefix(cleanSub, "../") || strings.HasPrefix(cleanSub, "/") {
					return nil, fmt.Errorf("repositories[%d].env_bindings[%q]: subpath %q escapes mount", i, k, sub)
				}
				if cleanSub != "." {
					target = guestPath + "/" + cleanSub
				}
			}
			if err := bindEnv(k, target); err != nil {
				return nil, err
			}
		}

		out = append(out, ResolvedRepository{
			RunRepository: r.Clone(),
			Name:          name,
			RelMount:      relMount,
			GuestPath:     guestPath,
			IsPrimary:     isPrimary,
			ResolvedEnv:   envMap,
		})
	}
	return out, nil
}
