package aocli

import (
	"strings"
	"testing"
)

func TestFormatBoundaryProposalSummaryContract(t *testing.T) {
	summary := FormatBoundaryProposalSummary(map[string]any{
		"id": "att-bp-1",
		"boundary_proposal": map[string]any{
			"pr_url":                 "https://forge.example/org/repo/pull/55",
			"proposal_pr_only":       true,
			"breaking_change":        true,
			"touched_proposal_paths": []any{"api/proto/v1/service.proto", "docs/adr/001.md"},
			"waiting_story_ids":      []any{"story-stage2-a"},
		},
	})
	for _, want := range []string{"[BREAKING]", "2 path(s)", "1 waiting", "https://forge.example/org/repo/pull/55"} {
		if !strings.Contains(summary, want) {
			t.Errorf("FormatBoundaryProposalSummary() = %q, missing %q", summary, want)
		}
	}

	if empty := FormatBoundaryProposalSummary(map[string]any{"id": "att-plain"}); empty != "" {
		t.Errorf("FormatBoundaryProposalSummary(plain) = %q, want empty", empty)
	}
}
