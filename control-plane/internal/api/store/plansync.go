package store

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
)

const (
	defaultPlanSyncInterval   = 30 * time.Second
	defaultPlanSyncBranch     = "main"
	defaultPlanSyncGitTimeout = 60 * time.Second
)

// PlanSyncConfig configures the internal Go pkg/openspec spec importer.
type PlanSyncConfig struct {
	Store        *Store
	Project      string
	StoreRoot    string
	RepoURL      string
	RepoBranch   string
	GitToken     string
	GitTimeout   time.Duration
	PollInterval time.Duration
	OnSynced     func(SyncSummary)
	Logger       *slog.Logger
	Now          func() time.Time
}

// SyncSummary reports the outcome of one PlanSyncer.SyncOnce pass.
type SyncSummary struct {
	Project            string
	SourceDigest       string
	EpicsUpserted      int
	StoriesUpserted    int
	StoriesPreserved   int
	StoriesStaled      int
	DependenciesSynced int
	ValidationErrors   []openspec.PlanError
	SyncedAt           time.Time
}

// PlanSyncer imports validated OpenSpec plans/breakdowns from a local Git
// spec-store checkout into api_store (replacing the legacy Python workbench
// plan-sync sidecar) while preserving Postgres RBAC approvals and audit trails.
type PlanSyncer struct {
	store        *Store
	project      string
	storeRoot    string
	repoURL      string
	repoBranch   string
	gitToken     string
	gitTimeout   time.Duration
	pollInterval time.Duration
	onSynced     func(SyncSummary)
	log          *slog.Logger
	nowFn        func() time.Time
}

// NewPlanSyncer validates cfg and constructs a PlanSyncer.
func NewPlanSyncer(cfg PlanSyncConfig) (*PlanSyncer, error) {
	if cfg.Store == nil {
		return nil, domain.NewError(domain.ErrCodeValidation, "plan sync store is required")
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
		nowFn = cfg.Store.now
	}
	return &PlanSyncer{
		store:        cfg.Store,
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
// transactionally upserts epics, stories, and story_dependencies into api_store.
//
// Invariants:
//   - Validation errors fail closed without modifying existing DB rows.
//   - Existing Postgres RBAC status (approved/rejected/canceled/etc.) and
//     approval_audit rows are preserved whenever a story's story_digest is unchanged.
//   - When a previously approved or queued story's story_digest changes,
//     needs_reapproval is flagged true and status resets to draft so an approver
//     must re-approve the modified specification before execution.
func (p *PlanSyncer) SyncOnce(ctx context.Context) (SyncSummary, error) {
	if err := p.store.checkOpen(); err != nil {
		return SyncSummary{}, err
	}
	now := p.nowFn().UTC()
	summary := SyncSummary{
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

	tx, err := p.store.db.BeginTx(ctx, nil)
	if err != nil {
		return summary, fmt.Errorf("begin plan sync tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	epicIDByChange := make(map[string]string)
	storyIDByPlanKey := make(map[string]string)
	syncedBlockedIDs := make([]string, 0, len(res.Graph.Nodes))

	for _, node := range res.Graph.Nodes {
		if node.Kind != "epic" {
			continue
		}
		epicID := p.scopedID(node.Change)
		ep, err := p.store.upsertEpicTx(ctx, tx, domain.Epic{
			ID:           epicID,
			Project:      p.project,
			ChangeName:   node.Change,
			Title:        node.Title,
			Body:         node.Body,
			Source:       domain.StorySourceOpenSpec,
			HasSpec:      node.HasSpec,
			Depth:        node.Depth,
			SourceDigest: res.Graph.SourceDigest,
		})
		if err != nil {
			return summary, fmt.Errorf("upsert epic %q: %w", node.Change, err)
		}
		epicIDByChange[node.Change] = ep.ID
		syncedBlockedIDs = append(syncedBlockedIDs, ep.ID)
		summary.EpicsUpserted++
	}

	nowEpoch := timeToEpoch(now)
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

		existing, lookupErr := p.store.getStoryByPlanKeyTx(ctx, tx, p.project, node.PlanKey)
		switch {
		case domain.IsCode(lookupErr, domain.ErrCodeNotFound):
			initialStatus := domain.StoryStatusDraft
			if len(meta.DeliveredBy) > 0 {
				initialStatus = domain.StoryStatusDelivered
			}
			if _, execErr := tx.ExecContext(
				ctx,
				p.store.rebind(`
					INSERT INTO stories (
						id, plan_key, epic_id, project, change_name, story_key, title, body,
						deliverable_kind, source, status, repository, review_mode, depth, has_spec,
						covers_json, acceptance_criteria_json, story_digest, approved_digest,
						needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
						created_at, updated_at
					) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'openspec', ?, ?, ?, ?, ?, ?, ?, ?, '', 0, ?, ?, '{}', 'plansync', ?, ?)
				`),
				storyID, node.PlanKey, epicID, p.project, node.Change, storyKey,
				collapseWhitespace(node.Title), node.Body, delivKind, string(initialStatus),
				repo, reviewMode, node.Depth, boolToInt(node.HasSpec),
				marshalJSONSlice(node.Covers), marshalJSONSlice(node.AcceptanceCriteria),
				strings.TrimSpace(meta.Digest), supersedes, marshalJSONSlice(meta.DeliveredBy),
				nowEpoch, nowEpoch,
			); execErr != nil {
				return summary, fmt.Errorf("insert openspec story %q: %w", node.PlanKey, execErr)
			}
			storyIDByPlanKey[node.PlanKey] = storyID
			syncedBlockedIDs = append(syncedBlockedIDs, storyID)
			summary.StoriesUpserted++
		case lookupErr != nil:
			return summary, fmt.Errorf("lookup story %q: %w", node.PlanKey, lookupErr)
		default:
			nextStatus := existing.Status
			nextNeedsReapproval := existing.NeedsReapproval
			newDigest := strings.TrimSpace(meta.Digest)

			if existing.StoryDigest == newDigest {
				summary.StoriesPreserved++
			} else if existing.Status != domain.StoryStatusDelivered {
				switch existing.Status {
				case domain.StoryStatusApproved, domain.StoryStatusQueued:
					nextStatus = domain.StoryStatusDraft
					nextNeedsReapproval = true
					summary.StoriesStaled++
				case domain.StoryStatusRunning:
					nextNeedsReapproval = true
					summary.StoriesStaled++
				default:
					if existing.ApprovedDigest != "" && existing.ApprovedDigest != newDigest {
						nextNeedsReapproval = true
						summary.StoriesStaled++
					}
				}
			}

			if _, execErr := tx.ExecContext(
				ctx,
				p.store.rebind(`
					UPDATE stories
					SET epic_id = ?, change_name = ?, story_key = ?, title = ?, body = ?,
						deliverable_kind = ?, status = ?, repository = ?, review_mode = ?,
						depth = ?, has_spec = ?, covers_json = ?, acceptance_criteria_json = ?,
						story_digest = ?, needs_reapproval = ?, supersedes = ?,
						delivered_by_json = ?, updated_at = ?
					WHERE id = ?
				`),
				epicID, node.Change, storyKey, collapseWhitespace(node.Title), node.Body,
				delivKind, string(nextStatus), repo, reviewMode,
				node.Depth, boolToInt(node.HasSpec), marshalJSONSlice(node.Covers),
				marshalJSONSlice(node.AcceptanceCriteria), newDigest,
				boolToInt(nextNeedsReapproval), supersedes, marshalJSONSlice(meta.DeliveredBy),
				nowEpoch, existing.ID,
			); execErr != nil {
				return summary, fmt.Errorf("update openspec story %q: %w", existing.ID, execErr)
			}
			storyIDByPlanKey[node.PlanKey] = existing.ID
			syncedBlockedIDs = append(syncedBlockedIDs, existing.ID)
			summary.StoriesUpserted++
		}
	}

	// Replace dependency edges strictly for the synced OpenSpec epics/stories,
	// leaving any native Postgres stories' dependencies untouched.
	for _, blockedID := range syncedBlockedIDs {
		if _, execErr := tx.ExecContext(
			ctx,
			p.store.rebind("DELETE FROM story_dependencies WHERE blocked_id = ?"),
			blockedID,
		); execErr != nil {
			return summary, fmt.Errorf("clear dependencies for %q: %w", blockedID, execErr)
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

	for _, edge := range res.Graph.Blocks {
		kind := domain.DependencyBlocks
		if !strings.Contains(edge.Blocker, "/") && !strings.Contains(edge.Blocked, "/") {
			kind = domain.DependencyEpicBlocks
		}
		blockerID := resolveNodeID(edge.Blocker)
		blockedID := resolveNodeID(edge.Blocked)
		if _, execErr := tx.ExecContext(
			ctx,
			p.store.rebind(`
				INSERT INTO story_dependencies (blocker_id, blocked_id, kind, created_at)
				VALUES (?, ?, ?, ?)
				ON CONFLICT (blocker_id, blocked_id, kind) DO NOTHING
			`),
			blockerID, blockedID, string(kind), nowEpoch,
		); execErr != nil {
			return summary, fmt.Errorf("insert dependency %q -> %q: %w", blockerID, blockedID, execErr)
		}
		summary.DependenciesSynced++
	}

	if err := tx.Commit(); err != nil {
		return summary, fmt.Errorf("commit plan sync: %w", err)
	}
	return summary, nil
}

// Run executes an initial SyncOnce pass and then periodically re-syncs the
// OpenSpec store on PollInterval until ctx is canceled.
func (p *PlanSyncer) Run(ctx context.Context) error {
	p.runPass(ctx)

	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			p.runPass(ctx)
		}
	}
}

func (p *PlanSyncer) runPass(ctx context.Context) {
	if p.repoURL != "" {
		if err := p.syncGitRepo(ctx); err != nil {
			p.log.Warn("openspec git sync failed",
				slog.String("project", p.project),
				slog.String("store_root", p.storeRoot),
				slog.String("repo_url", p.repoURL),
				slog.String("branch", p.repoBranch),
				slog.String("error", err.Error()),
			)
		}
	}
	if _, err := os.Stat(filepath.Join(p.storeRoot, "openspec")); os.IsNotExist(err) {
		if p.repoURL != "" {
			p.log.Warn("openspec plan sync skipped: openspec directory missing after git sync",
				slog.String("project", p.project),
				slog.String("store_root", p.storeRoot),
				slog.String("repo_url", p.repoURL),
			)
		} else {
			p.log.Debug("openspec plan sync skipped: spec store not initialized",
				slog.String("project", p.project),
				slog.String("store_root", p.storeRoot),
			)
		}
		return
	}
	summary, err := p.SyncOnce(ctx)
	if err != nil {
		p.log.Warn("openspec plan sync failed",
			slog.String("project", p.project),
			slog.String("store_root", p.storeRoot),
			slog.Int("validation_errors", len(summary.ValidationErrors)),
			slog.String("error", err.Error()),
		)
		return
	}
	if p.onSynced != nil {
		p.onSynced(summary)
	}
	p.log.Info("openspec plan sync completed",
		slog.String("project", p.project),
		slog.String("source_digest", summary.SourceDigest),
		slog.Int("epics_upserted", summary.EpicsUpserted),
		slog.Int("stories_upserted", summary.StoriesUpserted),
		slog.Int("stories_preserved", summary.StoriesPreserved),
		slog.Int("stories_staled", summary.StoriesStaled),
		slog.Int("dependencies_synced", summary.DependenciesSynced),
	)
}

// syncGitRepo initializes or fast-forwards StoreRoot from p.repoURL (branch
// p.repoBranch) using git with non-interactive env auth so stateless emptyDir
// pods self-hydrate without a sidecar container or RWO PVC.
func (p *PlanSyncer) syncGitRepo(ctx context.Context) error {
	if err := os.MkdirAll(p.storeRoot, 0o750); err != nil {
		return fmt.Errorf("create store root %q: %w", p.storeRoot, err)
	}
	gitDir := filepath.Join(p.storeRoot, ".git")
	if _, err := os.Stat(gitDir); os.IsNotExist(err) {
		if err := p.runGit(ctx, "init", "--quiet"); err != nil {
			return fmt.Errorf("git init: %w", err)
		}
		if err := p.runGit(ctx, "remote", "add", "origin", p.repoURL); err != nil {
			if setErr := p.runGit(ctx, "remote", "set-url", "origin", p.repoURL); setErr != nil {
				return fmt.Errorf("git remote add/set-url: %w", setErr)
			}
		}
	} else if err != nil {
		return fmt.Errorf("stat .git: %w", err)
	} else {
		if err := p.runGit(ctx, "remote", "set-url", "origin", p.repoURL); err != nil {
			return fmt.Errorf("git remote set-url: %w", err)
		}
	}

	if err := p.runGit(ctx, "fetch", "--depth=1", "--quiet", "origin", p.repoBranch); err != nil {
		return fmt.Errorf("git fetch origin %s: %w", p.repoBranch, err)
	}
	if err := p.runGit(ctx, "checkout", "--force", "--quiet", "-B", p.repoBranch, "FETCH_HEAD"); err != nil {
		return fmt.Errorf("git checkout FETCH_HEAD: %w", err)
	}
	return nil
}

func (p *PlanSyncer) runGit(ctx context.Context, args ...string) error {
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
			return fmt.Errorf("%w: %s", err, msg)
		}
		return err
	}
	return nil
}

func (p *PlanSyncer) scopedID(key string) string {
	if p.project == "" {
		return key
	}
	return p.project + ":" + key
}
