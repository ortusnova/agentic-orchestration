package apihttp

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

type stubBoundaryProposalService struct {
	items []BoundaryProposalReviewDTO
}

func (s stubBoundaryProposalService) ListBoundaryProposals(_ context.Context, project string, includeResolved bool) ([]BoundaryProposalReviewDTO, error) {
	out := make([]BoundaryProposalReviewDTO, 0, len(s.items))
	for _, it := range s.items {
		if project != "" && it.Project != project {
			continue
		}
		if !includeResolved && it.Status != "" && it.Status != domain.AttentionStatusPending {
			continue
		}
		out = append(out, it)
	}
	return out, nil
}

func TestBoundaryProposalReviewServiceContract(t *testing.T) {
	dto := ToBoundaryProposalReviewDTO(domain.BoundaryProposalReview{
		AttentionItemID:      "att-101",
		WorkstreamID:         "ws-101",
		Project:              "demo",
		WorkClassID:          "arch-proposal",
		PRURL:                "https://forge.example/org/demo/pull/101",
		PRNumber:             101,
		TouchedProposalPaths: []string{"api/openapi.yaml"},
		BoundaryDiffSummary:  "## OpenAPI diff\n- Breaking response change",
		BreakingChange:       true,
		ProposalPROnly:       true,
		WaitingStoryIDs:      []string{"story-stage2-1"},
		Status:               domain.AttentionStatusPending,
	})
	if !dto.ForgeMergeRequired {
		t.Fatal("ToBoundaryProposalReviewDTO must always enforce ForgeMergeRequired=true")
	}

	raw, err := json.Marshal(dto)
	if err != nil {
		t.Fatalf("marshal dto: %v", err)
	}
	var decoded BoundaryProposalReviewDTO
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal dto: %v", err)
	}
	if decoded.AttentionItemID != "att-101" || !decoded.BreakingChange || !decoded.ForgeMergeRequired {
		t.Fatalf("unexpected decoded dto: %+v", decoded)
	}
	if !slices.Equal(decoded.TouchedProposalPaths, []string{"api/openapi.yaml"}) {
		t.Errorf("decoded TouchedProposalPaths = %v", decoded.TouchedProposalPaths)
	}
	if !slices.Equal(decoded.WaitingStoryIDs, []string{"story-stage2-1"}) {
		t.Errorf("decoded WaitingStoryIDs = %v", decoded.WaitingStoryIDs)
	}

	var svc BoundaryProposalReviewService = stubBoundaryProposalService{items: []BoundaryProposalReviewDTO{dto}}
	got, err := svc.ListBoundaryProposals(context.Background(), "demo", false)
	if err != nil || len(got) != 1 {
		t.Fatalf("ListBoundaryProposals = %+v, err=%v; want 1 item", got, err)
	}
}
