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
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/bundles"
)

var (
	seedRepoSlugRE = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)
)

type onDemandBundleSeeder struct {
	cfg        Config
	workStore  *store.Store
	bStore     bundles.Store
	log        *slog.Logger
	gitBin     string
	cloneURLFn func(cfg Config, repo string) string

	keyMu   sync.Mutex
	keyLock map[string]*sync.Mutex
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
		keyLock:    make(map[string]*sync.Mutex),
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

func (s *onDemandBundleSeeder) lockForKey(key string) *sync.Mutex {
	s.keyMu.Lock()
	defer s.keyMu.Unlock()
	m := s.keyLock[key]
	if m == nil {
		m = &sync.Mutex{}
		s.keyLock[key] = m
	}
	return m
}

// Seed materializes "<workstream>/seed.bundle" or
// "<workstream>/siblings/<owner>/<repo>.bundle" on demand from the configured
// Git forge into bStore. Returns (false, nil) for non-seed keys or when no
// repository can be resolved so standard 404 handling is preserved.
func (s *onDemandBundleSeeder) Seed(ctx context.Context, key string, query url.Values) (bool, error) {
	repo, baseBranch, fromLedger, ok := s.resolveTarget(ctx, key, query)
	if !ok {
		return false, nil
	}
	if !validSeedRepo(repo) {
		return false, fmt.Errorf("invalid seed repository %q", repo)
	}
	if !validSeedBranch(baseBranch) {
		return false, fmt.Errorf("invalid seed branch %q", baseBranch)
	}
	if !fromLedger && !s.repoAllowed(repo) {
		return false, fmt.Errorf("repository %q is outside configured forge_repos allowlist", repo)
	}

	mu := s.lockForKey(key)
	mu.Lock()
	defer mu.Unlock()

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
			slog.String("key", key),
			slog.String("repo", repo),
			slog.String("base_branch", baseBranch),
		)
	}
	return true, nil
}

func (s *onDemandBundleSeeder) lookupWorkstream(ctx context.Context, wsID string) (domain.Workstream, bool) {
	if s.workStore == nil || strings.TrimSpace(wsID) == "" {
		return domain.Workstream{}, false
	}
	readOne := func(tid domain.TenantID) (domain.Workstream, bool) {
		var ws domain.Workstream
		err := s.workStore.Read(ctx, tid, func(repos store.Repos) error {
			var getErr error
			ws, getErr = repos.Execution.GetWorkstream(ctx, wsID)
			return getErr
		})
		if err != nil {
			return domain.Workstream{}, false
		}
		return ws, true
	}

	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		return readOne(p.TenantID.Normalized())
	}
	if !s.cfg.MultiTenant {
		tid := domain.TenantID(s.cfg.DefaultTenantID).Normalized()
		if tid.IsEmpty() {
			tid = domain.DefaultTenantID
		}
		return readOne(tid)
	}

	var tenants []domain.Tenant
	if err := s.workStore.System(ctx, func(sys system.Repos) error {
		var listErr error
		tenants, listErr = sys.Tenants.ListTenants(ctx)
		return listErr
	}); err != nil {
		return domain.Workstream{}, false
	}
	var matched domain.Workstream
	matchCount := 0
	for _, t := range tenants {
		if t.Status != domain.TenantStatusActive {
			continue
		}
		if ws, ok := readOne(t.ID); ok {
			matched = ws
			matchCount++
			if matchCount > 1 {
				// Fail closed on ambiguous workstream ID across tenants.
				return domain.Workstream{}, false
			}
		}
	}
	return matched, matchCount == 1
}

func (s *onDemandBundleSeeder) resolveTarget(ctx context.Context, key string, query url.Values) (repo, baseBranch string, fromLedger, ok bool) {
	parts := strings.Split(key, "/")
	switch {
	case len(parts) == 2 && parts[1] == "seed.bundle":
		wsID := parts[0]
		qRepo := strings.TrimSpace(query.Get("repo"))
		qBranch := strings.TrimSpace(query.Get("base_branch"))
		if ws, found := s.lookupWorkstream(ctx, wsID); found {
			wsRepo := firstNonEmpty(
				stringMetaVal(ws.Metadata, "repository"),
				stringMetaVal(ws.Metadata, "repo"),
			)
			wsBranch := firstNonEmpty(
				stringMetaVal(ws.Metadata, "base_branch"),
				stringMetaVal(ws.Metadata, "branch"),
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

func (s *onDemandBundleSeeder) repoAllowed(repo string) bool {
	if len(s.cfg.ForgeRepos) == 0 {
		return true
	}
	for _, raw := range s.cfg.ForgeRepos {
		if strings.EqualFold(strings.TrimSpace(raw), repo) {
			return true
		}
	}
	return false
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
	if tok := strings.TrimSpace(s.cfg.ForgeToken); tok != "" && (strings.HasPrefix(cloneURL, "https://") || strings.HasPrefix(cloneURL, "http://")) {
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
