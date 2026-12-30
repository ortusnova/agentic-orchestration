package main

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/bundles"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/cirehearsal"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/forge"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func buildForgeServices(cfg Config, st *store.Store, forgeHTTPClient *http.Client, log *slog.Logger) (*apihttp.ForgeSyncService, apihttp.SpecPRClient, error) {
	tok := strings.TrimSpace(cfg.ForgeToken.Expose())
	if tok == "" && strings.TrimSpace(cfg.ForgeTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.ForgeTokenFile)
		if err != nil {
			return nil, nil, fmt.Errorf("read forge token file: %w", err)
		}
		tok = s
	}
	fk := domain.ForgeKind(strings.ToLower(strings.TrimSpace(cfg.ForgeKind)))
	var forgeClient apihttp.ForgeClient
	var specPRClient apihttp.SpecPRClient
	if strings.TrimSpace(cfg.ForgeURL) != "" && fk != "" {
		fc, err := apihttp.NewHTTPForgeClient(fk, cfg.ForgeURL, tok, forgeHTTPClient)
		if err != nil {
			return nil, nil, err
		}
		forgeClient = fc
		sc, err := apihttp.NewHTTPSpecPRClient(fk, cfg.ForgeURL, tok, forgeHTTPClient)
		if err != nil {
			return nil, nil, err
		}
		specPRClient = sc
	}
	if forgeClient == nil && strings.TrimSpace(cfg.ForgeWebhookSecret.Expose()) == "" {
		return nil, specPRClient, nil
	}
	svc, err := apihttp.NewForgeSyncService(apihttp.ForgeSyncConfig{
		Store:            st,
		Client:           forgeClient,
		ForgeKind:        fk,
		WebhookSecret:    cfg.ForgeWebhookSecret.Expose(),
		UseTenantCatalog: true,
		Logger:           log,
	})
	if err != nil {
		return nil, nil, err
	}
	return svc, specPRClient, nil
}

// mintedGitHubHygienePRClient mints a short-lived repository-scoped GitHub App
// installation token (contents:write, pull_requests:write) per hygiene PR call,
// falling back to fallback when GitHub App minting is unavailable.
type mintedGitHubHygienePRClient struct {
	baseURL    string
	minter     tokens.ForgeMinter
	httpClient *http.Client
	fallback   ports.HygienePRClient
}

func (c *mintedGitHubHygienePRClient) OpenHygienePR(ctx context.Context, req ports.HygienePRRequest) (ports.HygienePRResult, error) {
	if c.minter != nil {
		minted, err := c.minter.MintRepositoryToken(ctx, tokens.ForgeRepoGrant{
			Repository: req.Owner + "/" + req.Repo,
			Access:     "write",
			Permissions: map[string]string{
				"contents":      "write",
				"pull_requests": "write",
			},
		})
		if err == nil && strings.TrimSpace(minted.Token) != "" {
			prov, pErr := forge.NewGitHubProvider(c.baseURL, minted.Token, c.httpClient)
			if pErr != nil {
				return ports.HygienePRResult{}, pErr
			}
			return prov.OpenHygienePR(ctx, req)
		}
		if c.fallback == nil {
			if err != nil {
				return ports.HygienePRResult{}, &ports.ForgeError{
					Forge:   domain.ForgeKindGitHub,
					Message: "mint repository token for hygiene PR failed",
					Cause:   err,
				}
			}
			return ports.HygienePRResult{}, &ports.ForgeError{
				Forge:   domain.ForgeKindGitHub,
				Message: "minted repository token for hygiene PR was empty",
			}
		}
	}
	if c.fallback == nil {
		return ports.HygienePRResult{}, &ports.ForgeError{
			Forge:   domain.ForgeKindGitHub,
			Message: "planning store PR writer is not configured",
		}
	}
	return c.fallback.OpenHygienePR(ctx, req)
}

func buildHygienePRClient(
	cfg Config,
	specPRClient apihttp.SpecPRClient,
	forgeMinter tokens.ForgeMinter,
	forgeHTTPClient *http.Client,
) ports.HygienePRClient {
	var fallback ports.HygienePRClient
	if hc, ok := specPRClient.(ports.HygienePRClient); ok {
		fallback = hc
	}
	fk := domain.ForgeKind(strings.ToLower(strings.TrimSpace(cfg.ForgeKind)))
	if forgeMinter != nil && (fk == "" || fk == domain.ForgeKindGitHub) {
		baseURL := strings.TrimSpace(cfg.ForgeURL)
		if baseURL == "" {
			baseURL = strings.TrimSpace(cfg.GitHubAppBaseURL)
		}
		return &mintedGitHubHygienePRClient{
			baseURL:    baseURL,
			minter:     forgeMinter,
			httpClient: forgeHTTPClient,
			fallback:   fallback,
		}
	}
	return fallback
}

func resolveForgeToken(cfg Config) (string, error) {
	tok := strings.TrimSpace(cfg.ForgeToken.Expose())
	if tok == "" && strings.TrimSpace(cfg.ForgeTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.ForgeTokenFile)
		if err != nil {
			return "", err
		}
		tok = s
	}
	return tok, nil
}

// specStoreGitToken returns the configured forge token only when specRepoURL
// targets the same Git host as the configured forge, preventing credential
// leakage (and bogus 401s against anonymous public mirrors) across hosts.
func specStoreGitToken(cfg Config, specRepoURL string) (string, error) {
	rawURL := strings.TrimSpace(specRepoURL)
	if rawURL == "" || strings.HasPrefix(rawURL, "/") {
		return "", nil
	}
	var repoHost string
	if parsedRepo, parseErr := url.Parse(rawURL); parseErr == nil {
		repoHost = strings.ToLower(parsedRepo.Hostname())
	}
	if repoHost == "" {
		return "", nil
	}
	forgeKind := strings.ToLower(strings.TrimSpace(cfg.ForgeKind))
	forgeHost := ""
	if strings.TrimSpace(cfg.ForgeURL) != "" {
		if parsedForge, ferr := url.Parse(strings.TrimSpace(cfg.ForgeURL)); ferr == nil {
			forgeHost = strings.ToLower(parsedForge.Hostname())
		}
	}
	sameHost := false
	switch {
	case forgeHost != "" && repoHost == forgeHost:
		sameHost = true
	case (forgeKind == "github" || forgeHost == "api.github.com") && repoHost == "github.com":
		sameHost = true
	case forgeKind == "" && forgeHost == "" && repoHost == "github.com":
		sameHost = true
	}
	if !sameHost {
		return "", nil
	}
	return resolveForgeToken(cfg)
}

func resolveSpecStoreRemote(cfg Config, catalog *workclass.Catalog) (string, string) {
	repo := strings.TrimSpace(cfg.SpecStoreRepo)
	branch := strings.TrimSpace(cfg.SpecStoreBranch)
	if catalog != nil {
		if ps := catalog.PlanningStore(); ps != nil {
			if repo == "" {
				repo = strings.TrimSpace(ps.Repo)
			}
			if branch == "" {
				branch = strings.TrimSpace(ps.Branch)
			}
		}
	}
	if branch == "" {
		branch = "main"
	}
	if repo == "" {
		return "", branch
	}
	if strings.Contains(repo, "://") || strings.HasPrefix(repo, "/") {
		return repo, branch
	}
	// Owner/repo slug -> HTTP(S) git remote URL.
	return forgeGitCloneURL(cfg, repo), branch
}

func buildPlanSyncBackgroundTask(
	cfg Config,
	st *store.Store,
	catalog *workclass.Catalog,
	projectsCfg []apihttp.ProjectConfig,
	projReg *apihttp.ProjectRegistry,
	log *slog.Logger,
) (func(ctx context.Context), error) {
	if strings.TrimSpace(cfg.SpecStorePath) == "" {
		return nil, nil
	}
	projSlug := "default"
	if len(projectsCfg) > 0 && projectsCfg[0].Slug != "" {
		projSlug = projectsCfg[0].Slug
	}
	specRepoURL, specRepoBranch := resolveSpecStoreRemote(cfg, catalog)
	gitToken, err := specStoreGitToken(cfg, specRepoURL)
	if err != nil {
		return nil, fmt.Errorf("resolve spec-store forge token: %w", err)
	}
	// Single configuration plane: both single-tenant (1 tenant row) and
	// multi-tenant (N tenant rows) execute the exact same active-tenant
	// DB catalog plan-sync loop, reusing per-(tenant, project) PlanSyncer
	// instances so git-clone/fetch and digest-skip state work identically.
	interval := cfg.PlanSyncInterval
	if interval <= 0 {
		interval = 60 * time.Second
	}
	return func(bgCtx context.Context) {
		type syncKey struct {
			tenantID domain.TenantID
			slug     string
		}
		syncers := make(map[syncKey]*store.PlanSyncer)
		syncAllTenants := func() {
			var tenants []domain.Tenant
			if err := st.System(bgCtx, func(sys system.Repos) error {
				var lerr error
				tenants, lerr = sys.Tenants.ListTenants(bgCtx)
				return lerr
			}); err != nil {
				return
			}
			for _, t := range tenants {
				if t.Status != domain.TenantStatusActive {
					continue
				}
				var dbProjects []domain.ProjectRecord
				_ = st.Read(bgCtx, t.ID, func(repos store.Repos) error {
					var perr error
					dbProjects, perr = repos.Catalog.ListProjects(bgCtx, store.ProjectFilter{})
					return perr
				})
				slugs := make([]string, 0, max(1, len(dbProjects)))
				for _, p := range dbProjects {
					if strings.TrimSpace(p.Slug) != "" {
						slugs = append(slugs, p.Slug)
					}
				}
				if len(slugs) == 0 {
					slugs = []string{projSlug}
				}
				for _, slug := range slugs {
					k := syncKey{tenantID: t.ID, slug: slug}
					syncer, ok := syncers[k]
					if !ok {
						tid := t.ID
						projectSlug := slug
						var serr error
						syncer, serr = store.NewPlanSyncer(st, store.PlanSyncConfig{
							TenantID:     tid,
							Project:      projectSlug,
							StoreRoot:    cfg.SpecStorePath,
							RepoURL:      specRepoURL,
							RepoBranch:   specRepoBranch,
							GitToken:     gitToken,
							PollInterval: interval,
							OnSynced: func(_ store.PlanSyncSummary) {
								_, _ = projReg.Rebuild(apihttp.ContextWithTenantID(bgCtx, tid), projectSlug)
							},
							Logger: log,
						})
						if serr != nil {
							continue
						}
						syncers[k] = syncer
					}
					syncer.RunPass(bgCtx)
				}
			}
		}
		syncAllTenants()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-bgCtx.Done():
				return
			case <-ticker.C:
				syncAllTenants()
			}
		}
	}, nil
}

func buildBundlesHandler(cfg Config, st *store.Store, tokenSvc *tokens.Service, resolvedControlToken string, log *slog.Logger) (bundles.Store, *bundles.Handler, error) {
	var bStore bundles.Store
	var err error
	switch {
	case strings.TrimSpace(cfg.BundlesS3Endpoint) != "" && strings.TrimSpace(cfg.BundlesS3Bucket) != "":
		bStore, err = bundles.NewS3Store(bundles.S3StoreConfig{
			Endpoint:        cfg.BundlesS3Endpoint,
			Bucket:          cfg.BundlesS3Bucket,
			Region:          cfg.BundlesS3Region,
			AccessKeyID:     cfg.BundlesS3Access,
			SecretAccessKey: cfg.BundlesS3Secret,
		})
	case strings.TrimSpace(cfg.BundlesDir) != "":
		bStore, err = bundles.NewLocalStore(bundles.LocalStoreConfig{
			RootDir: cfg.BundlesDir,
		})
	default:
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	var introspectGrant func(ctx context.Context, tok string) (bundles.GrantInfo, error)
	if tokenSvc != nil {
		introspectGrant = func(ctx context.Context, tok string) (bundles.GrantInfo, error) {
			g, iErr := tokenSvc.Introspect(ctx, tok)
			if iErr != nil || g == nil {
				return bundles.GrantInfo{}, iErr
			}
			return bundles.GrantInfo{
				Active:    true,
				TenantID:  g.TenantID,
				Job:       g.Job,
				SessionID: g.SessionID,
			}, nil
		}
	}
	var authTokens []secret.Secret
	if resolvedControlToken != "" {
		authTokens = []secret.Secret{secret.New(resolvedControlToken)}
	}
	if len(authTokens) == 0 && introspectGrant == nil {
		return bStore, nil, nil
	}
	h, err := bundles.NewHandler(bundles.HandlerConfig{
		Store:           bStore,
		AuthTokens:      authTokens,
		IntrospectGrant: introspectGrant,
		SeedOnDemand:    newOnDemandBundleSeeder(cfg, st, bStore, log),
		Logger:          log,
	})
	if err != nil {
		return nil, nil, err
	}
	return bStore, h, nil
}

// bundlesSnapshotStoreAdapter adapts bundles.Store (NamespaceCheckpoints) to
// apihttp.WorkspaceSnapshotStore without coupling api_http to internal/bundles.
type bundlesSnapshotStoreAdapter struct {
	store bundles.Store
}

func (a *bundlesSnapshotStoreAdapter) PutSnapshot(ctx context.Context, tenantID domain.TenantID, key string, r io.Reader, expectedSHA256 string, maxBytes int64) (apihttp.WorkspaceSnapshotMeta, error) {
	tctx := bundles.ContextWithTenant(ctx, string(tenantID.Normalized()))
	meta, err := a.store.Put(tctx, bundles.NamespaceCheckpoints, key, r, bundles.PutOptions{
		ContentType:    "application/gzip",
		ExpectedSHA256: expectedSHA256,
		MaxBytes:       maxBytes,
	})
	if err != nil {
		return apihttp.WorkspaceSnapshotMeta{}, mapBundlesSnapshotErr(err)
	}
	return apihttp.WorkspaceSnapshotMeta{
		Key:         meta.Key,
		Size:        meta.Size,
		SHA256:      meta.SHA256,
		ContentType: meta.ContentType,
	}, nil
}

func (a *bundlesSnapshotStoreAdapter) GetSnapshot(ctx context.Context, tenantID domain.TenantID, key string) (io.ReadCloser, apihttp.WorkspaceSnapshotMeta, error) {
	tctx := bundles.ContextWithTenant(ctx, string(tenantID.Normalized()))
	rc, meta, err := a.store.Get(tctx, bundles.NamespaceCheckpoints, key)
	if err != nil {
		return nil, apihttp.WorkspaceSnapshotMeta{}, mapBundlesSnapshotErr(err)
	}
	return rc, apihttp.WorkspaceSnapshotMeta{
		Key:         meta.Key,
		Size:        meta.Size,
		SHA256:      meta.SHA256,
		ContentType: meta.ContentType,
	}, nil
}

func (a *bundlesSnapshotStoreAdapter) HeadSnapshot(ctx context.Context, tenantID domain.TenantID, key string) (apihttp.WorkspaceSnapshotMeta, error) {
	tctx := bundles.ContextWithTenant(ctx, string(tenantID.Normalized()))
	meta, err := a.store.Head(tctx, bundles.NamespaceCheckpoints, key)
	if err != nil {
		return apihttp.WorkspaceSnapshotMeta{}, mapBundlesSnapshotErr(err)
	}
	return apihttp.WorkspaceSnapshotMeta{
		Key:         meta.Key,
		Size:        meta.Size,
		SHA256:      meta.SHA256,
		ContentType: meta.ContentType,
	}, nil
}

func mapBundlesSnapshotErr(err error) error {
	switch {
	case errors.Is(err, bundles.ErrNotFound):
		return apihttp.ErrSnapshotNotFound
	case errors.Is(err, bundles.ErrTooLarge):
		return apihttp.ErrSnapshotTooLarge
	case errors.Is(err, bundles.ErrIntegrityMismatch):
		return apihttp.ErrSnapshotIntegrityMismatch
	case errors.Is(err, bundles.ErrInvalidKey):
		return apihttp.ErrSnapshotInvalidKey
	default:
		return err
	}
}

func buildCIRehearsalPoller(cfg Config, st *store.Store, resolvedControlToken string, log *slog.Logger) (*cirehearsal.Poller, error) {
	if !cfg.CIRehearsalEnable {
		return nil, nil
	}
	if strings.TrimSpace(cfg.GitHubAppID) == "" || cfg.GitHubAppInstallationID <= 0 || strings.TrimSpace(cfg.GitHubAppPrivateKeyFile) == "" {
		return nil, fmt.Errorf("ci rehearsal requires -github-app-id, -github-app-installation-id, and -github-app-key-file")
	}
	ghClient, err := cirehearsal.NewGitHubAppClient(cirehearsal.GitHubAppConfig{
		AppID:          cfg.GitHubAppID,
		InstallationID: cfg.GitHubAppInstallationID,
		PrivateKeyFile: cfg.GitHubAppPrivateKeyFile,
		BaseURL:        cfg.GitHubAppBaseURL,
	})
	if err != nil {
		return nil, err
	}
	hatchetDisp, err := newCanonicalCIRehearsalHatchetAdapter(cfg)
	if err != nil {
		return nil, err
	}
	repos := make([]cirehearsal.RepoConfig, 0, len(cfg.CIRehearsalRepos))
	for _, r := range cfg.CIRehearsalRepos {
		key := strings.ToLower(strings.TrimSpace(r))
		repos = append(repos, cirehearsal.RepoConfig{
			Repository:    r,
			Baseline:      cfg.CIRehearsalBaseline,
			BoundaryPaths: cfg.CIRehearsalBoundaryPaths[key],
			Timeout:       cfg.CIRehearsalTimeout,
		})
	}
	return cirehearsal.NewPoller(cirehearsal.PollerConfig{
		DeployEnv:          cfg.DeployEnv,
		Repositories:       repos,
		PollInterval:       cfg.CIRehearsalInterval,
		RehearsalTimeout:   cfg.CIRehearsalTimeout,
		GitHub:             ghClient,
		Dispatcher:         hatchetDisp,
		WorkerLister:       hatchetDisp,
		RefreshDispatcher:  hatchetDisp,
		BaselineName:       cfg.CIRehearsalBaseline,
		BaselineHashRepo:   cfg.CIRehearsalBaselineHashRepo,
		BaselineHashRef:    cfg.CIRehearsalBaselineHashRef,
		BaselineHashPath:   cfg.CIRehearsalBaselineHashPath,
		MaxRefreshFailures: cfg.CIRehearsalMaxRefreshFailures,
		Waiter:             hatchetDisp,
		Locker:             newCIRehearsalPollLocker(st, cfg.DeployEnv),
		AsyncWait:          true,
		ControlTokens:      []string{resolvedControlToken},
		Logger:             log,
	})
}

func ciRehearsalPollLockKey(deployEnv string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("ao-control:cirehearsal:poller:"))
	_, _ = h.Write([]byte(strings.TrimSpace(deployEnv)))
	return int64(h.Sum64() & 0x7fffffffffffffff)
}

func newCIRehearsalPollLocker(st *store.Store, deployEnv string) cirehearsal.PollLocker {
	if st != nil {
		return &storePollLocker{
			store:   st,
			lockKey: ciRehearsalPollLockKey(deployEnv),
		}
	}
	return &localPollLocker{}
}

type localPollLocker struct {
	mu sync.Mutex
}

func (l *localPollLocker) TryLock(_ context.Context) (func(), bool, error) {
	if !l.mu.TryLock() {
		return nil, false, nil
	}
	var once sync.Once
	return func() { once.Do(l.mu.Unlock) }, true, nil
}

type storePollLocker struct {
	store   *store.Store
	lockKey int64
}

func (l *storePollLocker) TryLock(ctx context.Context) (func(), bool, error) {
	return l.store.TryAdvisoryLock(ctx, l.lockKey)
}
