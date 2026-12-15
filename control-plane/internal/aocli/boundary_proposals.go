package aocli

import (
	"fmt"
	"strings"
)

// FormatBoundaryProposalSummary returns a concise, tool-agnostic one-line
// summary for a Stage 1 boundary-proposal inbox item (highlighting breaking
// changes, touched proposal path count, waiting Stage 2 story count, and PR
// review URL). Returns empty string when item has no boundary proposal metadata.
func FormatBoundaryProposalSummary(item map[string]any) string {
	if item == nil {
		return ""
	}
	bp, _ := item["boundary_proposal"].(map[string]any)
	meta, _ := item["metadata"].(map[string]any)
	if bp == nil && meta == nil {
		return ""
	}

	breaking := boolField(bp, "breaking_change") || boolField(meta, "breaking_change")
	proposalOnly := boolField(bp, "proposal_pr_only") || boolField(meta, "proposal_pr_only")
	paths := stringSliceField(bp, "touched_proposal_paths")
	if len(paths) == 0 {
		paths = stringSliceField(meta, "touched_proposal_paths")
	}
	waiting := stringSliceField(bp, "waiting_story_ids")
	if len(waiting) == 0 {
		waiting = stringSliceField(meta, "waiting_story_ids")
	}
	prURL := stringField(bp, "pr_url", "")
	if prURL == "" {
		prURL = stringField(meta, "pr_url", stringField(item, "url", ""))
	}

	if !breaking && !proposalOnly && len(paths) == 0 && len(waiting) == 0 {
		return ""
	}

	var parts []string
	if breaking {
		parts = append(parts, "[BREAKING]")
	} else {
		parts = append(parts, "[PROPOSAL]")
	}
	if len(paths) > 0 {
		parts = append(parts, fmt.Sprintf("%d path(s)", len(paths)))
	}
	if len(waiting) > 0 {
		parts = append(parts, fmt.Sprintf("%d waiting", len(waiting)))
	}
	if prURL != "" {
		parts = append(parts, "PR: "+prURL)
	}
	return strings.Join(parts, " ")
}

func boolField(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	switch v := m[key].(type) {
	case bool:
		return v
	case string:
		return strings.EqualFold(strings.TrimSpace(v), "true")
	default:
		return false
	}
}

func stringSliceField(m map[string]any, key string) []string {
	if m == nil {
		return nil
	}
	switch v := m[key].(type) {
	case []string:
		return v
	case []any:
		out := make([]string, 0, len(v))
		for _, elem := range v {
			if s, ok := elem.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
		return out
	default:
		return nil
	}
}
