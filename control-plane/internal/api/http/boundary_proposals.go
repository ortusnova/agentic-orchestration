package apihttp

import (
	"context"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// BoundaryProposalReviewDTO is the tool-agnostic JSON wire contract surfacing
// Stage 1 boundary proposals (PR URL, touched proposal paths, optional
// boundary_diff_summary Markdown, breaking_change flag, and waiting Stage 2
// dependent stories). ForgeMergeRequired is always true so ao-control never
// bypasses forge branch protection or CODEOWNERS merge custody.
type BoundaryProposalReviewDTO struct {
	AttentionItemID      string                 `json:"attention_item_id"`
	WorkstreamID         string                 `json:"workstream_id,omitempty"`
	Project              string                 `json:"project,omitempty"`
	WorkClass            string                 `json:"work_class,omitempty"`
	PRURL                string                 `json:"pr_url,omitempty"`
	PRNumber             int                    `json:"pr_number,omitempty"`
	TouchedProposalPaths []string               `json:"touched_proposal_paths"`
	BoundaryDiffSummary  string                 `json:"boundary_diff_summary,omitempty"`
	BreakingChange       bool                   `json:"breaking_change"`
	ProposalPROnly       bool                   `json:"proposal_pr_only"`
	WaitingStoryIDs      []string               `json:"waiting_story_ids"`
	Status               domain.AttentionStatus `json:"status,omitempty"`
	ForgeMergeRequired   bool                   `json:"forge_merge_required"`
}

// BoundaryProposalReviewService is the stable contract interface implemented by
// the control-plane boundary-proposal review surface.
type BoundaryProposalReviewService interface {
	ListBoundaryProposals(ctx context.Context, project string, includeResolved bool) ([]BoundaryProposalReviewDTO, error)
}

// ToBoundaryProposalReviewDTO converts a domain.BoundaryProposalReview into its
// wire DTO, guaranteeing non-nil slices and ForgeMergeRequired=true.
func ToBoundaryProposalReviewDTO(rev domain.BoundaryProposalReview) BoundaryProposalReviewDTO {
	touched := slices.Clone(rev.TouchedProposalPaths)
	if touched == nil {
		touched = []string{}
	}
	waiting := slices.Clone(rev.WaitingStoryIDs)
	if waiting == nil {
		waiting = []string{}
	}
	return BoundaryProposalReviewDTO{
		AttentionItemID:      rev.AttentionItemID,
		WorkstreamID:         rev.WorkstreamID,
		Project:              rev.Project,
		WorkClass:            rev.WorkClassID,
		PRURL:                rev.PRURL,
		PRNumber:             rev.PRNumber,
		TouchedProposalPaths: touched,
		BoundaryDiffSummary:  rev.BoundaryDiffSummary,
		BreakingChange:       rev.BreakingChange,
		ProposalPROnly:       rev.ProposalPROnly,
		WaitingStoryIDs:      waiting,
		Status:               rev.Status,
		ForgeMergeRequired:   true,
	}
}

type boundaryProposalStore interface {
	store.TenantTxRunner
}

// StoreBoundaryProposalService implements BoundaryProposalReviewService backed
// by api_store, correlating Stage 1 boundary-proposal attention items with
// dependent Stage 2 stories blocked on Stage 1 merge.
type StoreBoundaryProposalService struct {
	store           boundaryProposalStore
	multiTenant     bool
	defaultTenantID domain.TenantID
}

// NewStoreBoundaryProposalService creates a StoreBoundaryProposalService over st.
func NewStoreBoundaryProposalService(st boundaryProposalStore) *StoreBoundaryProposalService {
	return &StoreBoundaryProposalService{store: st, defaultTenantID: domain.DefaultTenantID}
}

// NewStoreBoundaryProposalServiceWithTenantConfig creates a tenant-aware
// StoreBoundaryProposalService that fails closed when multiTenant is true and
// no verified tenant context is bound on ctx.
func NewStoreBoundaryProposalServiceWithTenantConfig(st boundaryProposalStore, multiTenant bool, defaultTenantID domain.TenantID) *StoreBoundaryProposalService {
	dt := defaultTenantID.Normalized()
	if multiTenant {
		dt = ""
	} else if dt.IsEmpty() {
		dt = domain.DefaultTenantID
	}
	return &StoreBoundaryProposalService{
		store:           st,
		multiTenant:     multiTenant,
		defaultTenantID: dt,
	}
}

// ListBoundaryProposals returns all generic Stage 1 boundary proposals for
// project (or all projects when empty), enriched with non-terminal Stage 2
// dependent story IDs from the work ledger.
func (s *StoreBoundaryProposalService) ListBoundaryProposals(ctx context.Context, project string, includeResolved bool) ([]BoundaryProposalReviewDTO, error) {
	if s == nil || s.store == nil {
		return []BoundaryProposalReviewDTO{}, nil
	}
	fallback := s.defaultTenantID
	if s.multiTenant {
		fallback = ""
	}
	tenantID, err := tenantIDFromContext(ctx, fallback)
	if err != nil {
		return nil, err
	}
	cleanProject := strings.TrimSpace(project)
	var (
		items            []domain.AttentionItem
		waitingByBlocker map[string][]string
	)
	err = s.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var readErr error
		items, readErr = repos.Execution.ListAttentionItems(ctx, store.AttentionFilter{
			Project:         cleanProject,
			IncludeResolved: includeResolved,
		})
		if readErr != nil {
			return readErr
		}
		waitingByBlocker = loadWaitingStoriesByBlockerFromRepos(ctx, repos, cleanProject)
		return nil
	})
	if err != nil {
		return nil, err
	}
	ranked := domain.RankAttentionItems(items)
	out := make([]BoundaryProposalReviewDTO, 0)
	for _, it := range ranked {
		waiting := waitingStoriesForAttentionItem(it, waitingByBlocker)
		rev, ok := domain.ExtractBoundaryProposalReview(it, waiting)
		if !ok {
			continue
		}
		if err := domain.ValidateBoundaryProposalReview(rev); err != nil {
			continue
		}
		out = append(out, ToBoundaryProposalReviewDTO(rev))
	}
	return out, nil
}

func loadWaitingStoriesByBlockerFromRepos(ctx context.Context, repos store.Repos, project string) map[string][]string {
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
		storyByID[stItem.ID] = stItem
		if stItem.PlanKey != "" {
			planKeyToID[stItem.PlanKey] = stItem.ID
		}
	}

	out := make(map[string][]string)
	for _, dep := range deps {
		blocked, exists := storyByID[dep.BlockedID]
		if !exists {
			continue
		}
		if blocked.Status == domain.StoryStatusDelivered || blocked.Status == domain.StoryStatusCanceled || blocked.Status == domain.StoryStatusRejected {
			continue
		}
		out[dep.BlockerID] = append(out[dep.BlockerID], blocked.ID)
		if blockerStory, ok := storyByID[dep.BlockerID]; ok && blockerStory.PlanKey != "" {
			out[blockerStory.PlanKey] = append(out[blockerStory.PlanKey], blocked.ID)
		}
	}
	// Also map planKey -> blockerID aliases if needed.
	for pk, id := range planKeyToID {
		if waiting, ok := out[id]; ok && len(waiting) > 0 {
			out[pk] = append(out[pk], waiting...)
		}
	}
	return out
}

func waitingStoriesForAttentionItem(it domain.AttentionItem, byBlocker map[string][]string) []string {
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
