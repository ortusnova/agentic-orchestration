package service

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// GovernanceService is the transport-agnostic, DI-injectable core domain
// service governing backlog persistence snapshots, Stage 1 boundary proposal
// correlation, and cross-restart escalation deduplication.
type GovernanceService struct {
	store store.TenantTxRunner
}

// NewGovernanceService constructs a GovernanceService backed by st.
func NewGovernanceService(st store.TenantTxRunner) *GovernanceService {
	return &GovernanceService{store: st}
}

func (s *GovernanceService) checkStore() error {
	if s == nil || s.store == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "governance store not configured")
	}
	return nil
}

// BacklogSnapshot holds the consistent tenant-scoped ledger data needed to
// compute a project's BacklogProjection.
type BacklogSnapshot struct {
	Stories           []domain.Story
	Dependencies      []domain.StoryDependency
	DeliveredPlanKeys map[string]struct{}
	Workstreams       []domain.Workstream
}

// LoadBacklogSnapshot reads stories, dependencies, delivered plan keys, and
// workstreams for project within a single consistent tenant read transaction.
func (s *GovernanceService) LoadBacklogSnapshot(ctx context.Context, tid domain.TenantID, project string) (BacklogSnapshot, error) {
	if err := s.checkStore(); err != nil {
		return BacklogSnapshot{}, err
	}
	var snap BacklogSnapshot
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		snap, err = LoadBacklogSnapshotFromRepos(ctx, repos, project)
		return err
	}); err != nil {
		return BacklogSnapshot{}, err
	}
	return snap, nil
}

// LoadBacklogSnapshotFromRepos reads a BacklogSnapshot from an already-open
// tenant repository bundle.
func LoadBacklogSnapshotFromRepos(ctx context.Context, repos store.Repos, project string) (BacklogSnapshot, error) {
	stories, err := repos.Work.ListStories(ctx, store.StoryFilter{Project: project, Limit: 2000})
	if err != nil {
		return BacklogSnapshot{}, err
	}
	deps, err := repos.Work.ListStoryDependencies(ctx, "")
	if err != nil {
		return BacklogSnapshot{}, err
	}
	deliveredKeys, err := repos.Execution.DeliveredPlanKeys(ctx, project)
	if err != nil {
		return BacklogSnapshot{}, err
	}
	workstreams, err := repos.Execution.ListWorkstreams(ctx, store.WorkstreamFilter{Project: project})
	if err != nil {
		return BacklogSnapshot{}, err
	}
	return BacklogSnapshot{
		Stories:           stories,
		Dependencies:      deps,
		DeliveredPlanKeys: deliveredKeys,
		Workstreams:       workstreams,
	}, nil
}

// ListBoundaryProposalReviews returns validated Stage 1 boundary proposal
// reviews for project (or all projects when empty), enriched with non-terminal
// Stage 2 dependent story IDs from the work ledger.
func (s *GovernanceService) ListBoundaryProposalReviews(
	ctx context.Context,
	tid domain.TenantID,
	project string,
	includeResolved bool,
) ([]domain.BoundaryProposalReview, error) {
	if s == nil || s.store == nil {
		return []domain.BoundaryProposalReview{}, nil
	}
	cleanProject := strings.TrimSpace(project)
	var (
		items            []domain.AttentionItem
		waitingByBlocker map[string][]string
	)
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var readErr error
		items, readErr = repos.Execution.ListAttentionItems(ctx, store.AttentionFilter{
			Project:         cleanProject,
			IncludeResolved: includeResolved,
		})
		if readErr != nil {
			return readErr
		}
		waitingByBlocker = LoadWaitingStoriesByBlockerFromRepos(ctx, repos, cleanProject)
		return nil
	}); err != nil {
		return nil, err
	}
	ranked := domain.RankAttentionItems(items)
	out := make([]domain.BoundaryProposalReview, 0)
	for _, it := range ranked {
		waiting := WaitingStoriesForAttentionItem(it, waitingByBlocker)
		rev, ok := domain.ExtractBoundaryProposalReview(it, waiting)
		if !ok {
			continue
		}
		if err := domain.ValidateBoundaryProposalReview(rev); err != nil {
			continue
		}
		out = append(out, rev)
	}
	return out, nil
}

// LoadWaitingStoriesByBlockerFromRepos builds a map of blocker story ID/planKey
// to non-terminal dependent Stage 2 story IDs using an open tenant repo bundle.
func LoadWaitingStoriesByBlockerFromRepos(ctx context.Context, repos store.Repos, project string) map[string][]string {
	deps, err := repos.Work.ListStoryDependencies(ctx, "")
	if err != nil || len(deps) == 0 {
		return nil
	}
	stories, err := repos.Work.ListStories(ctx, store.StoryFilter{Project: project})
	if err != nil {
		return nil
	}
	storyByID := make(map[string]domain.Story, len(stories))
	planKeyToID := make(map[string]string, len(stories))
	for _, stItem := range stories {
		sid := stItem.ID.String()
		storyByID[sid] = stItem
		if stItem.PlanKey != "" {
			planKeyToID[stItem.PlanKey] = sid
		}
	}

	out := make(map[string][]string)
	for _, dep := range deps {
		blockedID := dep.BlockedID.String()
		blockerID := dep.BlockerID.String()
		blocked, exists := storyByID[blockedID]
		if !exists {
			continue
		}
		if blocked.Status == domain.StoryStatusDelivered || blocked.Status == domain.StoryStatusCanceled || blocked.Status == domain.StoryStatusRejected {
			continue
		}
		out[blockerID] = append(out[blockerID], blocked.ID.String())
		if blockerStory, ok := storyByID[blockerID]; ok && blockerStory.PlanKey != "" {
			out[blockerStory.PlanKey] = append(out[blockerStory.PlanKey], blocked.ID.String())
		}
	}
	for pk, id := range planKeyToID {
		if waiting, ok := out[id]; ok && len(waiting) > 0 {
			out[pk] = append(out[pk], waiting...)
		}
	}
	return out
}

// WaitingStoriesForAttentionItem returns the sorted, deduplicated Stage 2
// story IDs waiting on the Stage 1 story referenced in it.Metadata.
func WaitingStoriesForAttentionItem(it domain.AttentionItem, byBlocker map[string][]string) []string {
	if len(byBlocker) == 0 || it.Metadata == nil {
		return nil
	}
	var keys []string
	for _, metaKey := range []string{"stage1_story_id", "story_id", "plan_key"} {
		if raw, ok := it.Metadata[metaKey]; ok {
			if s, ok := raw.(string); ok && strings.TrimSpace(s) != "" {
				keys = append(keys, strings.TrimSpace(s))
			}
		}
	}
	if len(keys) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]bool)
	for _, k := range keys {
		for _, sid := range byBlocker[k] {
			if !seen[sid] {
				seen[sid] = true
				out = append(out, sid)
			}
		}
	}
	slices.Sort(out)
	return out
}

// HasRecentEscalationDuplicate checks persisted runtime attention items for a
// matching escalation dedup key created within dedupTTL of now.
func (s *GovernanceService) HasRecentEscalationDuplicate(
	ctx context.Context,
	tid domain.TenantID,
	esc domain.Escalation,
	key string,
	now time.Time,
	dedupTTL time.Duration,
) bool {
	if s == nil || s.store == nil || dedupTTL <= 0 {
		return false
	}
	var items []domain.AttentionItem
	err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var listErr error
		items, listErr = repos.Execution.ListAttentionItems(ctx, store.AttentionFilter{
			Kind:            esc.Kind,
			Category:        domain.AttentionCategoryRuntime,
			IncludeResolved: true,
		})
		return listErr
	})
	if err != nil {
		return false
	}
	cutoff := now.Add(-dedupTTL)
	for _, it := range items {
		if it.ID == esc.ID {
			continue
		}
		itKey := strings.TrimSpace(it.DedupKey)
		if itKey == "" {
			itKey = domain.Escalation{
				ID:           it.ID,
				Kind:         it.Kind,
				GateID:       it.GateID,
				WorkstreamID: it.WorkstreamID,
				Title:        it.Title,
			}.EffectiveDedupKey()
		}
		if itKey == key && it.CreatedAt.After(cutoff) {
			return true
		}
	}
	return false
}
