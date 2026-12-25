package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/bundles"
)

var (
	seedRepoSlugRE = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)
)

type seedKeyLock struct {
	mu   sync.Mutex
	refs int
}

type onDemandBundleSeeder struct {
	cfg        Config
	workStore  *store.Store
	bStore     bundles.Store
	log        *slog.Logger
	gitBin     string
	cloneURLFn func(cfg Config, repo string) string

	keyMu    sync.Mutex
	keyLocks map[string]*seedKeyLock
}

func newOnDemandBundleSeeder(cfg Config, workStore *store.Store, bStore bundles.Store, log *slog.Logger) func(ctx context.Context, key string, query url.Values) (bool, error) {
	if bStore == nil {
		return nil
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	s := &onDemandBundleSeeder{
		cfg:        cfg,
		workStore:  workStore,
		bStore:     bStore,
		log:        log,
		gitBin:     "git",
		cloneURLFn: forgeGitCloneURL,
		keyLocks:   make(map[string]*seedKeyLock),
	}
	return s.Seed
}

// forgeGitCloneURL maps an owner/repo slug to a Git HTTP(S) clone URL using
// cfg.ForgeURL when configured for forgejo or a non-api.github.com GitHub-compatible
// forge (such as an in-cluster fake-git fixture), preserving https://github.com/
// as the default when ForgeURL is empty or points to api.github.com.
func forgeGitCloneURL(c Config, repo string) string {
	slug := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(repo), "/"), ".git")
	forgeURL := strings.TrimSpace(c.ForgeURL)
	forgeKind := strings.ToLower(strings.TrimSpace(c.ForgeKind))
	if forgeURL != "" {
		switch forgeKind {
		case "forgejo":
			return strings.TrimRight(forgeURL, "/") + "/" + slug + ".git"
		case "github":
			if parsed, err := url.Parse(forgeURL); err == nil && parsed.Host != "" && !strings.EqualFold(parsed.Hostname(), "api.github.com") {
				return strings.TrimRight(forgeURL, "/") + "/" + slug + ".git"
			}
		}
	}
	return "https://github.com/" + slug + ".git"
}

func (s *onDemandBundleSeeder) acquireKeyLock(lockKey string) func() {
	s.keyMu.Lock()
	if s.keyLocks == nil {
		s.keyLocks = make(map[string]*seedKeyLock)
	}
	entry := s.keyLocks[lockKey]
	if entry == nil {
		entry = &seedKeyLock{}
		s.keyLocks[lockKey] = entry
	}
	entry.refs++
	s.keyMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.keyMu.Lock()
		entry.refs--
		if entry.refs <= 0 {
			delete(s.keyLocks, lockKey)
		}
		s.keyMu.Unlock()
	}
}

func (s *onDemandBundleSeeder) verifiedTenantID(ctx context.Context) (domain.TenantID, bool) {
	if tidStr, ok := bundles.TenantFromContext(ctx); ok && strings.TrimSpace(tidStr) != "" {
		tid := domain.TenantID(tidStr).Normalized()
		if tid.Validate() == nil {
			return tid, true
		}
		return "", false
	}
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		tid := p.TenantID.Normalized()
		if tid.Validate() == nil {
			return tid, true
		}
		return "", false
	}
	if !s.cfg.MultiTenant {
		tid := domain.TenantID(s.cfg.DefaultTenantID).Normalized()
		if tid.IsEmpty() {
			tid = domain.DefaultTenantID
		}
		return tid, true
	}
	return "", false
}

// Seed materializes "<workstream>/seed.bundle" or
// "<workstream>/siblings/<owner>/<repo>.bundle" on demand from the configured
// Git forge into bStore. Returns (false, nil) for non-seed keys or when no
// repository can be resolved so standard 404 handling is preserved.
func (s *onDemandBundleSeeder) Seed(ctx context.Context, key string, query url.Values) (bool, error) {
	tenantID, hasTenant := s.verifiedTenantID(ctx)
	if !hasTenant {
		return false, fmt.Errorf("verified tenant context is required for on-demand bundle seeding")
	}
	repo, baseBranch, fromLedger, ok := s.resolveTarget(ctx, tenantID, key, query)
	if !ok {
		return false, nil
	}
	if !validSeedRepo(repo) {
		return false, fmt.Errorf("invalid seed repository %q", repo)
	}
	if !validSeedBranch(baseBranch) {
		return false, fmt.Errorf("invalid seed branch %q", baseBranch)
	}
	if !fromLedger && !s.repoAllowed(ctx, tenantID, repo) {
		return false, fmt.Errorf("repository %q is not allowed for tenant %q", repo, tenantID)
	}

	unlock := s.acquireKeyLock(string(tenantID) + ":" + key)
	defer unlock()

	// Another replica request may have populated the object while we waited.
	if _, err := s.bStore.Head(ctx, bundles.NamespaceBundles, key); err == nil {
		return true, nil
	}

	bundlePath, cleanup, err := s.createBundle(ctx, repo, baseBranch)
	if err != nil {
		return false, err
	}
	defer cleanup()

	f, err := os.Open(bundlePath) // #nosec G304 -- temp file created in os.MkdirTemp by createBundle
	if err != nil {
		return false, fmt.Errorf("open generated seed bundle: %w", err)
	}
	defer func() { _ = f.Close() }()

	if _, err := s.bStore.Put(ctx, bundles.NamespaceBundles, key, f, bundles.PutOptions{
		ContentType: "application/octet-stream",
	}); err != nil {
		return false, fmt.Errorf("store generated seed bundle: %w", err)
	}
	if s.log != nil {
		s.log.Info("generated on-demand git seed bundle",
			slog.String("tenant_id", string(tenantID)),
			slog.String("key", key),
			slog.String("repo", repo),
			slog.String("base_branch", baseBranch),
		)
	}
	return true, nil
}

func (s *onDemandBundleSeeder) lookupWorkstream(ctx context.Context, tenantID domain.TenantID, wsID string) (domain.Workstream, bool) {
	if s.workStore == nil || strings.TrimSpace(wsID) == "" || tenantID.IsEmpty() {
		return domain.Workstream{}, false
	}
	var ws domain.Workstream
	err := s.workStore.Read(ctx, tenantID, func(repos store.Repos) error {
		var getErr error
		ws, getErr = repos.Execution.GetWorkstream(ctx, wsID)
		return getErr
	})
	if err != nil {
		return domain.Workstream{}, false
	}
	return ws, true
}

func (s *onDemandBundleSeeder) resolveTarget(ctx context.Context, tenantID domain.TenantID, key string, query url.Values) (repo, baseBranch string, fromLedger, ok bool) {
	parts := strings.Split(key, "/")
	switch {
	case len(parts) == 2 && parts[1] == "seed.bundle":
		wsID := parts[0]
		qRepo := strings.TrimSpace(query.Get("repo"))
		qBranch := strings.TrimSpace(query.Get("base_branch"))
		if ws, found := s.lookupWorkstream(ctx, tenantID, wsID); found {
			wsRepo := firstNonEmpty(
				ws.Repository,
				stringMetaVal(ws.Metadata, "repository"),
				stringMetaVal(ws.Metadata, "repo"),
			)
			wsBranch := firstNonEmpty(
				stringMetaVal(ws.Metadata, "base_branch"),
				stringMetaVal(ws.Metadata, "branch"),
				ws.Branch,
			)
			if wsRepo != "" {
				repo = wsRepo
				fromLedger = true
			}
			if wsBranch != "" {
				baseBranch = wsBranch
			}
		}
		if repo == "" && qRepo != "" {
			repo = qRepo
		}
		if baseBranch == "" {
			baseBranch = firstNonEmpty(qBranch, "main")
		}
		return repo, baseBranch, fromLedger, repo != ""
	case len(parts) == 4 && parts[1] == "siblings" && strings.HasSuffix(parts[3], ".bundle"):
		owner := parts[2]
		name := strings.TrimSuffix(parts[3], ".bundle")
		repo = owner + "/" + name
		baseBranch = firstNonEmpty(strings.TrimSpace(query.Get("base_branch")), "main")
		return repo, baseBranch, false, true
	default:
		return "", "", false, false
	}
}

func (s *onDemandBundleSeeder) repoAllowed(ctx context.Context, tenantID domain.TenantID, repo string) bool {
	// In single-tenant mode, static -forge-repos allowlists permitted repos.
	// In multi-tenant mode, NEVER allow global ForgeRepos to authorize cross-tenant
	// cloning; allow strictly repos registered in the verified tenant's DB
	// repositories catalog (or the tenant's own workstream ledger record via fromLedger).
	if !s.cfg.MultiTenant && len(s.cfg.ForgeRepos) > 0 {
		for _, raw := range s.cfg.ForgeRepos {
			if strings.EqualFold(strings.TrimSpace(raw), repo) {
				return true
			}
		}
	}
	// Fail closed unless repo is explicitly registered in the verified tenant's
	// DB repositories catalog. Never return true unconditionally.
	if s.workStore == nil || tenantID.IsEmpty() {
		return false
	}
	var allowed bool
	_ = s.workStore.Read(ctx, tenantID, func(repos store.Repos) error {
		recs, err := repos.Catalog.ListRepositories(ctx, store.RepositoryFilter{Limit: 1000})
		if err != nil {
			return err
		}
		for _, rec := range recs {
			if strings.EqualFold(strings.TrimSpace(rec.Slug), repo) {
				allowed = true
				return nil
			}
		}
		return nil
	})
	return allowed
}

func (s *onDemandBundleSeeder) resolveForgeToken() string {
	if tok := strings.TrimSpace(s.cfg.ForgeToken); tok != "" {
		return tok
	}
	if path := strings.TrimSpace(s.cfg.ForgeTokenFile); path != "" {
		if raw, err := os.ReadFile(path); err == nil { // #nosec G304 -- operator-configured forge token file
			return strings.TrimSpace(string(raw))
		}
	}
	return ""
}

func (s *onDemandBundleSeeder) createBundle(ctx context.Context, repo, baseBranch string) (string, func(), error) {
	tmpDir, err := os.MkdirTemp("", "ao-seed-bundle-*")
	if err != nil {
		return "", nil, fmt.Errorf("create seed temp dir: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }

	bareDir := filepath.Join(tmpDir, "repo.git")
	bundlePath := filepath.Join(tmpDir, "seed.bundle")

	cloneURL := s.cloneURLFn(s.cfg, repo)
	cctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	cloneArgs := []string{"-c", "core.askPass="}
	if tok := s.resolveForgeToken(); tok != "" && (strings.HasPrefix(cloneURL, "https://") || strings.HasPrefix(cloneURL, "http://")) {
		basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + tok))
		cloneArgs = append(cloneArgs, "-c", "http.extraHeader=Authorization: Basic "+basic)
	}
	cloneArgs = append(cloneArgs, "clone", "--quiet", "--bare", "--single-branch", "--branch", baseBranch, "--", cloneURL, bareDir)

	if err := runSeedGit(cctx, s.gitBin, cloneArgs...); err != nil {
		cleanup()
		return "", nil, fmt.Errorf("git clone %s (%s): %w", repo, baseBranch, err)
	}
	if err := runSeedGit(cctx, s.gitBin, "-C", bareDir, "bundle", "create", bundlePath, "HEAD", "refs/heads/"+baseBranch); err != nil {
		cleanup()
		return "", nil, fmt.Errorf("git bundle create %s (%s): %w", repo, baseBranch, err)
	}
	return bundlePath, cleanup, nil
}

func runSeedGit(ctx context.Context, gitBin string, args ...string) error {
	if gitBin == "" {
		gitBin = "git"
	}
	cmd := exec.CommandContext(ctx, gitBin, args...) // #nosec G204 -- controlled git binary and validated repo/branch args
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if len(msg) > 300 {
			msg = msg[:300]
		}
		return fmt.Errorf("%w: %s", err, msg)
	}
	return nil
}

func validSeedRepo(repo string) bool {
	return seedRepoSlugRE.MatchString(repo) && !strings.Contains(repo, "..")
}

func validSeedBranch(branch string) bool {
	if branch == "" || strings.HasPrefix(branch, "-") || strings.HasPrefix(branch, "/") ||
		strings.HasSuffix(branch, "/") || strings.HasSuffix(branch, ".") ||
		strings.HasSuffix(branch, ".lock") || strings.Contains(branch, "..") ||
		strings.Contains(branch, "//") || strings.Contains(branch, "@{") || branch == "@" {
		return false
	}
	for i := range len(branch) {
		c := branch[i]
		if c <= 0x20 || c >= 0x7f {
			return false
		}
		switch c {
		case '~', '^', ':', '?', '*', '[', '\\':
			return false
		}
	}
	return true
}

func stringMetaVal(meta map[string]any, key string) string {
	if meta == nil {
		return ""
	}
	v, _ := meta[key].(string)
	return strings.TrimSpace(v)
}
