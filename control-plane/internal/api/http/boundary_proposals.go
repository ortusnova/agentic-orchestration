package apihttp

import (
	"context"
	"slices"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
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
