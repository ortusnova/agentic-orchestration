package aocli

import (
	"strings"
	"testing"
)

func TestAOInboxRendersBoundaryProposalMetadata(t *testing.T) {
	table := FormatInboxTable([]map[string]any{
		{
			"id":            "att-bp-77",
			"severity":      "high",
			"kind":          "arch_boundary",
			"status":        "pending",
			"workstream_id": "ws-stage1-77",
			"title":         "Stage 1 Boundary Proposal",
			"boundary_proposal": map[string]any{
				"pr_url":                 "https://forge.example/example/service/pull/77",
				"proposal_pr_only":       true,
				"breaking_change":        true,
				"touched_proposal_paths": []any{"api/proto/v2/orders.proto"},
				"waiting_story_ids":      []any{"story-stage2-impl-a", "story-stage2-impl-b"},
			},
		},
	})
	for _, want := range []string{
		"[BREAKING]",
		"1 path(s)",
		"2 waiting",
		"PR: https://forge.example/example/service/pull/77",
	} {
		if !strings.Contains(table, want) {
			t.Errorf("FormatInboxTable() missing %q:\n%s", want, table)
		}
	}
}
