package tenant

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
)

const (
	defaultPlanSyncInterval   = 30 * time.Second
	defaultPlanSyncBranch     = "main"
	defaultPlanSyncGitTimeout = 60 * time.Second
)

// TenantTxRunner is the narrow Unit-of-Work boundary implemented by the root
// store.Store so PlanSyncer stays decoupled from concrete pool/driver wiring.
type TenantTxRunner interface {
	Read(ctx context.Context, tenantID domain.TenantID, fn func(Repos) error) error
	WithTx(ctx context.Context, tenantID domain.TenantID, fn func(Repos) error) error
}

// PlanSyncConfig configures the internal Go pkg/openspec spec importer.
type PlanSyncConfig struct {
	TenantID     domain.TenantID
	Project      string
	StoreRoot    string
	RepoURL      string
	RepoBranch   string
	GitToken     string
	GitTimeout   time.Duration
	PollInterval time.Duration
	OnSynced     func(PlanSyncSummary)
	Logger       *slog.Logger
	Now          func() time.Time
}

// PlanSyncSummary reports the outcome of one PlanSyncer.SyncOnce pass.
type PlanSyncSummary struct {
	TenantID           domain.TenantID
	Project            string
	SourceDigest       string
	EpicsUpserted      int
	StoriesUpserted    int
	StoriesPreserved   int
	StoriesStaled      int
	DependenciesSynced int
	SkippedUnchanged   bool
	ValidationErrors   []openspec.PlanError
	SyncedAt           time.Time
}

// PlanSyncer imports validated OpenSpec plans/breakdowns from a local Git
// spec-store checkout into tenant-scoped repositories via TenantTxRunner while
// preserving Postgres RBAC approvals and append-only audit trails.
type PlanSyncer struct {
	runner       TenantTxRunner
	tenantID     domain.TenantID
	project      string
	storeRoot    string
	repoURL      string
	repoBranch   string
	gitToken     string
	gitTimeout   time.Duration
	pollInterval time.Duration
	onSynced     func(PlanSyncSummary)
	log          *slog.Logger
	nowFn        func() time.Time

	mu                  sync.Mutex
	lastSyncedDigest    string
	lastSyncedGitHead   string
	gitRemoteConfigured bool
}

// NewPlanSyncer validates runner and cfg fail-closed and constructs a PlanSyncer.
func NewPlanSyncer(runner TenantTxRunner, cfg PlanSyncConfig) (*PlanSyncer, error) {
	if runner == nil {
		return nil, domain.NewError(domain.ErrCodeValidation, "plan sync runner is required")
	}
	tid := cfg.TenantID.Normalized()
	if err := tid.Validate(); err != nil {
		return nil, err
	}
	root := strings.TrimSpace(cfg.StoreRoot)
	if root == "" {
		return nil, domain.NewError(domain.ErrCodeValidation, "plan sync store_root is required")
	}
	repoURL := strings.TrimSpace(cfg.RepoURL)
	if repoURL != "" {
		if err := validatePlanSyncRepoURL(repoURL); err != nil {
			return nil, err
		}
	}
	repoBranch := strings.TrimSpace(cfg.RepoBranch)
	if repoBranch == "" {
		repoBranch = defaultPlanSyncBranch
	}
	if strings.HasPrefix(repoBranch, "-") || strings.ContainsAny(repoBranch, " \t\r\n") {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid plan sync repo_branch %q", cfg.RepoBranch))
	}
	interval := cfg.PollInterval
	if interval <= 0 {
		interval = defaultPlanSyncInterval
	}
	gitTimeout := cfg.GitTimeout
	if gitTimeout <= 0 {
		gitTimeout = defaultPlanSyncGitTimeout
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &PlanSyncer{
		runner:       runner,
		tenantID:     tid,
		project:      strings.TrimSpace(cfg.Project),
		storeRoot:    root,
		repoURL:      repoURL,
		repoBranch:   repoBranch,
		gitToken:     strings.TrimSpace(cfg.GitToken),
		gitTimeout:   gitTimeout,
		pollInterval: interval,
		onSynced:     cfg.OnSynced,
		log:          log,
		nowFn:        nowFn,
	}, nil
}

func validatePlanSyncRepoURL(raw string) error {
	if strings.HasPrefix(raw, "-") || strings.ContainsAny(raw, "\r\n\x00") {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid plan sync repo_url %q", raw))
	}
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil {
			return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("plan sync repo_url must be http(s) without embedded credentials: %q", raw))
		}
		return nil
	}
	if !filepath.IsAbs(raw) {
		return domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("plan sync repo_url must be http(s) URL or absolute local path: %q", raw))
	}
	return nil
}

// SyncOnce validates the local OpenSpec store via pkg/openspec.Validate and
// transactionally upserts epics, stories, and story_dependencies via
// TenantTxRunner.WithTx under the configured TenantID.
//
// Invariants:
//   - Validation errors fail closed without modifying existing DB rows.
//   - Existing Postgres RBAC status (approved/rejected/canceled/etc.) and
//     approval_audit rows are preserved whenever a story's story_digest is unchanged.
//   - When a previously approved or queued story's story_digest changes,
//     needs_reapproval is flagged true and status resets to draft so an approver
//     must re-approve the modified specification before execution.
func (p *PlanSyncer) SyncOnce(ctx context.Context) (PlanSyncSummary, error) {
	return p.sync(ctx, true)
}

func (p *PlanSyncer) sync(ctx context.Context, force bool) (PlanSyncSummary, error) {
	now := p.nowFn().UTC()
	summary := PlanSyncSummary{
		TenantID: p.tenantID,
		Project:  p.project,
		SyncedAt: now,
	}

	res, err := openspec.Validate(p.storeRoot)
	if err != nil {
		return summary, fmt.Errorf("openspec validate %q: %w", p.storeRoot, err)
	}
	if !res.OK() || res.Graph == nil {
		summary.ValidationErrors = slices.Clone(res.Errors)
		return summary, domain.NewError(
			domain.ErrCodeValidation,
			fmt.Sprintf("openspec validation failed with %d error(s)", len(res.Errors)),
		)
	}
	summary.SourceDigest = res.Graph.SourceDigest
	contentDigest := planSyncContentDigest(res)

	if !force && contentDigest != "" {
		p.mu.Lock()
		prevDigest := p.lastSyncedDigest
		p.mu.Unlock()
		if prevDigest == contentDigest {
			summary.SkippedUnchanged = true
			return summary, nil
		}
		if prevDigest == "" {
			if matched, matchErr := p.dbMatchesGraph(ctx, res.Graph); matchErr == nil && matched {
				p.mu.Lock()
				p.lastSyncedDigest = contentDigest
				p.mu.Unlock()
				summary.SkippedUnchanged = true
				return summary, nil
			}
		}
	}

	err = p.runner.WithTx(ctx, p.tenantID, func(repos Repos) error {
		tid, tidErr := repos.Work.requireTenant()
		if tidErr != nil {
			return tidErr
		}
		epicIDByChange := make(map[string]string)
		storyIDByPlanKey := make(map[string]string)
		syncedBlockedIDs := make([]string, 0, len(res.Graph.Nodes))

		for _, node := range res.Graph.Nodes {
			if node.Kind != "epic" {
				continue
			}
			epicID := p.scopedID(node.Change)
			ep, upErr := repos.Work.UpsertEpic(ctx, domain.Epic{
				ID:           domain.EpicID(epicID),
				Project:      p.project,
				ChangeName:   node.Change,
				Title:        node.Title,
				Body:         node.Body,
				Source:       domain.StorySourceOpenSpec,
				HasSpec:      node.HasSpec,
				Depth:        node.Depth,
				SourceDigest: res.Graph.SourceDigest,
			})
			if upErr != nil {
				return fmt.Errorf("upsert epic %q: %w", node.Change, upErr)
			}
			epicIDByChange[node.Change] = ep.ID.String()
			syncedBlockedIDs = append(syncedBlockedIDs, ep.ID.String())
			summary.EpicsUpserted++
		}

		for _, node := range res.Graph.Nodes {
			if node.Kind != "story" {
				continue
			}
			meta := res.Stories[node.PlanKey]
			epicID := epicIDByChange[node.Change]
			if epicID == "" {
				epicID = p.scopedID(node.Change)
			}
			storyID := p.scopedID(node.PlanKey)
			delivKind := "story"
			if node.DeliverableKind != nil && strings.TrimSpace(*node.DeliverableKind) != "" {
				delivKind = strings.TrimSpace(*node.DeliverableKind)
			}
			reviewMode := strings.TrimSpace(meta.Review)
			if reviewMode == "" {
				reviewMode = strings.TrimSpace(node.Review)
			}
			if reviewMode == "" {
				reviewMode = "human"
			}
			repo := strings.TrimSpace(meta.Repository)
			if repo == "" {
				repo = strings.TrimSpace(node.Repository)
			}
			supersedes := ""
			if meta.Supersedes != nil {
				supersedes = strings.TrimSpace(*meta.Supersedes)
			}
			storyKey := meta.ID
			if storyKey == "" {
				_, storyKey, _ = strings.Cut(node.PlanKey, "/")
			}

			outcome, upErr := repos.Work.upsertOpenSpecStory(ctx, openSpecStoryInput{
				ID:                 storyID,
				PlanKey:            node.PlanKey,
				EpicID:             epicID,
				Project:            p.project,
				ChangeName:         node.Change,
				StoryKey:           storyKey,
				Title:              node.Title,
				Body:               node.Body,
				DeliverableKind:    delivKind,
				Repository:         repo,
				ReviewMode:         reviewMode,
				Depth:              node.Depth,
				HasSpec:            node.HasSpec,
				Covers:             node.Covers,
				AcceptanceCriteria: node.AcceptanceCriteria,
				Digest:             meta.Digest,
				Supersedes:         supersedes,
				DeliveredBy:        meta.DeliveredBy,
				Now:                now,
			})
			if upErr != nil {
				return upErr
			}
			if outcome.Preserved {
				summary.StoriesPreserved++
			}
			if outcome.Staled {
				summary.StoriesStaled++
			}
			storyIDByPlanKey[node.PlanKey] = outcome.StoryID
			syncedBlockedIDs = append(syncedBlockedIDs, outcome.StoryID)
			summary.StoriesUpserted++
		}

		// Replace dependency edges strictly for the synced OpenSpec epics/stories,
		// leaving any native Postgres stories' dependencies untouched.
		for _, blockedID := range syncedBlockedIDs {
			if clearErr := repos.Work.clearStoryDependencies(ctx, tid, blockedID); clearErr != nil {
				return clearErr
			}
		}

		resolveNodeID := func(planKey string) string {
			if id, ok := storyIDByPlanKey[planKey]; ok {
				return id
			}
			if id, ok := epicIDByChange[planKey]; ok {
				return id
			}
			return p.scopedID(planKey)
		}

		nowEpoch := timeToEpoch(now)
		for _, edge := range res.Graph.Blocks {
			kind := domain.DependencyBlocks
			if !strings.Contains(edge.Blocker, "/") && !strings.Contains(edge.Blocked, "/") {
				kind = domain.DependencyEpicBlocks
			}
			blockerID := resolveNodeID(edge.Blocker)
			blockedID := resolveNodeID(edge.Blocked)
			if depErr := repos.Work.insertStoryDependency(ctx, tid, blockerID, blockedID, kind, nowEpoch); depErr != nil {
				return depErr
			}
			summary.DependenciesSynced++
		}
		return nil
	})
	if err != nil {
		return summary, err
	}

	p.mu.Lock()
	p.lastSyncedDigest = contentDigest
	p.mu.Unlock()
	return summary, nil
}

// planSyncContentDigest hashes the full validated graph and story metadata
// (including proposal-derived epic titles/bodies and spec presence, not only
// plan.yaml/breakdown.yaml) so any spec edit invalidates the idle skip cache.
func planSyncContentDigest(res *openspec.ValidationResult) string {
	if res == nil || res.Graph == nil {
		return ""
	}
	raw, err := openspec.CanonicalJSON(struct {
		Graph   *openspec.Graph               `json:"graph"`
		Stories map[string]openspec.StoryMeta `json:"stories"`
	}{
		Graph:   res.Graph,
		Stories: res.Stories,
	})
	if err != nil {
		return res.Graph.SourceDigest
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func (p *PlanSyncer) dbMatchesGraph(ctx context.Context, graph *openspec.Graph) (bool, error) {
	if graph == nil || graph.SourceDigest == "" {
		return false, nil
	}
	type epicSnapshot struct {
		title        string
		body         string
		hasSpec      bool
		depth        int
		sourceDigest string
	}
	expectedEpics := make(map[string]epicSnapshot)
	expectedStories := 0
	for _, node := range graph.Nodes {
		switch node.Kind {
		case "epic":
			title := collapseWhitespace(node.Title)
			if title == "" {
				title = strings.TrimSpace(node.Change)
			}
			expectedEpics[p.scopedID(node.Change)] = epicSnapshot{
				title:        title,
				body:         node.Body,
				hasSpec:      node.HasSpec,
				depth:        node.Depth,
				sourceDigest: strings.TrimSpace(graph.SourceDigest),
			}
		case "story":
			expectedStories++
		}
	}
	if len(expectedEpics) == 0 {
		return false, nil
	}

	var matched bool
	err := p.runner.Read(ctx, p.tenantID, func(repos Repos) error {
		epics, listErr := repos.Work.ListEpics(ctx, EpicFilter{
			Project: p.project,
			Source:  domain.StorySourceOpenSpec,
		})
		if listErr != nil {
			return listErr
		}
		if len(epics) != len(expectedEpics) {
			return nil
		}
		for _, ep := range epics {
			want, ok := expectedEpics[ep.ID.String()]
			if !ok {
				return nil
			}
			if ep.Title != want.title || ep.Body != want.body || ep.HasSpec != want.hasSpec || ep.Depth != want.depth || ep.SourceDigest != want.sourceDigest {
				return nil
			}
		}
		storyCount, countErr := repos.Work.countOpenSpecStories(ctx, p.project)
		if countErr != nil {
			return countErr
		}
		matched = storyCount == expectedStories
		return nil
	})
	if err != nil {
		return false, err
	}
	return matched, nil
}

// RunLoop executes an initial sync pass and then periodically re-syncs the
// OpenSpec store on PollInterval until ctx is canceled.
func (p *PlanSyncer) RunLoop(ctx context.Context) error {
	p.RunPass(ctx)

	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			p.RunPass(ctx)
		}
	}
}

// RunPass executes a single git-fetch (when RepoURL is configured) followed by
// OpenSpec validation and idempotent ledger reconciliation.
func (p *PlanSyncer) RunPass(ctx context.Context) {
	p.mu.Lock()
	hadInitialSync := p.lastSyncedDigest != ""
	p.mu.Unlock()

	var gitHead string
	if p.repoURL != "" {
		var err error
		gitHead, err = p.syncGitRepo(ctx)
		if err != nil {
			p.log.Warn("openspec git sync failed",
				slog.String("tenant_id", p.tenantID.String()),
				slog.String("project", p.project),
				slog.String("store_root", p.storeRoot),
				slog.String("repo_url", p.repoURL),
				slog.String("branch", p.repoBranch),
				slog.String("error", err.Error()),
			)
		} else if gitHead != "" {
			p.mu.Lock()
			unchangedHead := p.lastSyncedGitHead == gitHead && p.lastSyncedDigest != ""
			digest := p.lastSyncedDigest
			p.mu.Unlock()
			if unchangedHead {
				p.log.Debug("openspec plan sync skipped: git head unchanged",
					slog.String("tenant_id", p.tenantID.String()),
					slog.String("project", p.project),
					slog.String("git_head", gitHead),
					slog.String("source_digest", digest),
				)
				return
			}
		}
	}
	if _, err := os.Stat(filepath.Join(p.storeRoot, "openspec")); os.IsNotExist(err) {
		if p.repoURL != "" {
			p.log.Warn("openspec plan sync skipped: openspec directory missing after git sync",
				slog.String("tenant_id", p.tenantID.String()),
				slog.String("project", p.project),
				slog.String("store_root", p.storeRoot),
				slog.String("repo_url", p.repoURL),
			)
		} else {
			p.log.Debug("openspec plan sync skipped: spec store not initialized",
				slog.String("tenant_id", p.tenantID.String()),
				slog.String("project", p.project),
				slog.String("store_root", p.storeRoot),
			)
		}
		return
	}
	summary, err := p.sync(ctx, false)
	if err != nil {
		p.log.Warn("openspec plan sync failed",
			slog.String("tenant_id", p.tenantID.String()),
			slog.String("project", p.project),
			slog.String("store_root", p.storeRoot),
			slog.Int("validation_errors", len(summary.ValidationErrors)),
			slog.String("error", err.Error()),
		)
		return
	}
	if gitHead != "" {
		p.mu.Lock()
		p.lastSyncedGitHead = gitHead
		p.mu.Unlock()
	}
	if summary.SkippedUnchanged {
		if !hadInitialSync {
			if p.onSynced != nil {
				p.onSynced(summary)
			}
			p.log.Info("openspec plan sync already up to date in store",
				slog.String("tenant_id", p.tenantID.String()),
				slog.String("project", p.project),
				slog.String("source_digest", summary.SourceDigest),
			)
			return
		}
		p.log.Debug("openspec plan sync skipped: source digest unchanged",
			slog.String("tenant_id", p.tenantID.String()),
			slog.String("project", p.project),
			slog.String("source_digest", summary.SourceDigest),
		)
		return
	}
	if p.onSynced != nil {
		p.onSynced(summary)
	}
	p.log.Info("openspec plan sync completed",
		slog.String("tenant_id", p.tenantID.String()),
		slog.String("project", p.project),
		slog.String("source_digest", summary.SourceDigest),
		slog.Int("epics_upserted", summary.EpicsUpserted),
		slog.Int("stories_upserted", summary.StoriesUpserted),
		slog.Int("stories_preserved", summary.StoriesPreserved),
		slog.Int("stories_staled", summary.StoriesStaled),
		slog.Int("dependencies_synced", summary.DependenciesSynced),
	)
}

func (p *PlanSyncer) syncGitRepo(ctx context.Context) (string, error) {
	if err := os.MkdirAll(p.storeRoot, 0o750); err != nil {
		return "", fmt.Errorf("create store root %q: %w", p.storeRoot, err)
	}
	gitDir := filepath.Join(p.storeRoot, ".git")
	if _, err := os.Stat(gitDir); os.IsNotExist(err) {
		if err := p.runGit(ctx, "init", "--quiet"); err != nil {
			return "", fmt.Errorf("git init: %w", err)
		}
		if err := p.runGit(ctx, "remote", "add", "origin", p.repoURL); err != nil {
			if setErr := p.runGit(ctx, "remote", "set-url", "origin", p.repoURL); setErr != nil {
				return "", fmt.Errorf("git remote add/set-url: %w", setErr)
			}
		}
		p.mu.Lock()
		p.gitRemoteConfigured = true
		p.mu.Unlock()
	} else if err != nil {
		return "", fmt.Errorf("stat .git: %w", err)
	} else {
		p.mu.Lock()
		configured := p.gitRemoteConfigured
		p.mu.Unlock()
		if !configured {
			if err := p.runGit(ctx, "remote", "set-url", "origin", p.repoURL); err != nil {
				return "", fmt.Errorf("git remote set-url: %w", err)
			}
			p.mu.Lock()
			p.gitRemoteConfigured = true
			p.mu.Unlock()
		}
	}

	if err := p.runGit(ctx, "fetch", "--depth=1", "--quiet", "origin", p.repoBranch); err != nil {
		return "", fmt.Errorf("git fetch origin %s: %w", p.repoBranch, err)
	}
	fetchHead, err := p.runGitOutput(ctx, "rev-parse", "--verify", "FETCH_HEAD")
	if err != nil {
		return "", fmt.Errorf("git rev-parse FETCH_HEAD: %w", err)
	}
	curHead, _ := p.runGitOutput(ctx, "rev-parse", "--verify", "HEAD")
	if curHead == "" || curHead != fetchHead {
		if err := p.runGit(ctx, "checkout", "--force", "--quiet", "-B", p.repoBranch, "FETCH_HEAD"); err != nil {
			return "", fmt.Errorf("git checkout FETCH_HEAD: %w", err)
		}
	}
	return fetchHead, nil
}

func (p *PlanSyncer) runGit(ctx context.Context, args ...string) error {
	_, err := p.runGitOutput(ctx, args...)
	return err
}

func (p *PlanSyncer) runGitOutput(ctx context.Context, args ...string) (string, error) {
	runCtx, cancel := context.WithTimeout(ctx, p.gitTimeout)
	defer cancel()

	fullArgs := append([]string{"-C", p.storeRoot}, args...)
	cmd := exec.CommandContext(runCtx, "git", fullArgs...) // #nosec G204 -- fixed git binary with validated repoURL/branch
	env := append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	if p.gitToken != "" && (strings.HasPrefix(p.repoURL, "https://") || strings.HasPrefix(p.repoURL, "http://")) {
		basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + p.gitToken))
		env = append(env,
			"GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0=http.extraHeader",
			"GIT_CONFIG_VALUE_0=Authorization: Basic "+basic,
		)
	}
	cmd.Env = env
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(out.String())
		if p.gitToken != "" {
			msg = strings.ReplaceAll(msg, p.gitToken, "[REDACTED]")
		}
		if len(msg) > 400 {
			msg = msg[:400] + "..."
		}
		if msg != "" {
			return "", fmt.Errorf("%w: %s", err, msg)
		}
		return "", err
	}
	return strings.TrimSpace(out.String()), nil
}

func (p *PlanSyncer) scopedID(key string) string {
	if p.project == "" {
		return key
	}
	return p.project + ":" + key
}
