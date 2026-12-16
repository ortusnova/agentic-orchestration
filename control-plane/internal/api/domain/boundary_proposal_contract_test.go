package domain

import (
	"slices"
	"testing"
)

func TestBoundaryProposalReviewContract(t *testing.T) {
	valid := BoundaryProposalReview{
		AttentionItemID:      "att-bp-1",
		WorkstreamID:         "ws-bp-1",
		Project:              "service-alpha",
		WorkClassID:          "arch-proposal",
		PRURL:                "https://forge.example/org/service/pull/77",
		PRNumber:             77,
		TouchedProposalPaths: []string{"api/proto/v1/orders.proto", "docs/adr/0009.md"},
		BoundaryDiffSummary:  "## Breaking schema change\n- Renamed RPC field",
		BreakingChange:       true,
		ProposalPROnly:       true,
		WaitingStoryIDs:      []string{"story-stage2-a", "story-stage2-b"},
		Status:               AttentionStatusPending,
	}
	if err := ValidateBoundaryProposalReview(valid); err != nil {
		t.Fatalf("ValidateBoundaryProposalReview(valid) failed: %v", err)
	}

	// Reject missing identifier/URL, negative PR number, and traversal paths fail-closed.
	for _, bad := range []BoundaryProposalReview{
		{},
		{AttentionItemID: "att-1", PRNumber: -1},
		{AttentionItemID: "att-1", TouchedProposalPaths: []string{"../secrets.yaml"}},
		{AttentionItemID: "att-1", TouchedProposalPaths: []string{"/etc/passwd"}},
		{AttentionItemID: "att-1", Status: AttentionStatus("unknown")},
	} {
		if err := ValidateBoundaryProposalReview(bad); err == nil {
			t.Errorf("ValidateBoundaryProposalReview(%+v) = nil, want error", bad)
		}
	}

	// Extract generic boundary proposal review metadata from AttentionItem.
	item := AttentionItem{
		ID:           "att-bp-2",
		Kind:         AttentionKindArchBoundary,
		WorkstreamID: "ws-bp-2",
		Project:      "service-alpha",
		Status:       AttentionStatusPending,
		URL:          "https://forge.example/org/service/pull/88",
		Metadata: map[string]any{
			"work_class":             "arch-proposal",
			"pr_number":              "88",
			"proposal_pr_only":       "true",
			"breaking_change":        "true",
			"boundary_diff_summary":  "## Schema Diff\n- Added endpoint",
			"touched_proposal_paths": `["api/proto/v1/orders.proto"]`,
		},
	}
	got, ok := ExtractBoundaryProposalReview(item, []string{"story-stage2-b", "story-stage2-a"})
	if !ok {
		t.Fatal("ExtractBoundaryProposalReview returned ok=false, want true")
	}
	if got.PRNumber != 88 || !got.ProposalPROnly || !got.BreakingChange {
		t.Fatalf("unexpected extracted review: %+v", got)
	}
	if !slices.Equal(got.TouchedProposalPaths, []string{"api/proto/v1/orders.proto"}) {
		t.Errorf("TouchedProposalPaths = %v", got.TouchedProposalPaths)
	}
	if !slices.Equal(got.WaitingStoryIDs, []string{"story-stage2-a", "story-stage2-b"}) {
		t.Errorf("WaitingStoryIDs = %v", got.WaitingStoryIDs)
	}

	// Non-proposal attention item returns ok=false.
	plain := AttentionItem{
		ID:     "att-plain",
		Kind:   AttentionKindIncidentBrief,
		Status: AttentionStatusPending,
	}
	if _, ok := ExtractBoundaryProposalReview(plain, nil); ok {
		t.Error("ExtractBoundaryProposalReview(plain) returned ok=true, want false")
	}
}
