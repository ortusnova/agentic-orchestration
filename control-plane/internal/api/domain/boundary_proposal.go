package domain

import (
	"fmt"
	"slices"
	"strings"
)

// BoundaryProposalReview captures the generic, tool-agnostic Stage 1 boundary
// proposal review contract surfaced across ao-control and ao inbox.
// It makes zero assumptions about which architecture/schema linter (if any)
// produced BoundaryDiffSummary (e.g. protobuf/buf, OpenAPI, Terraform, ADRs,
// or repository-specific architecture checks).
type BoundaryProposalReview struct {
	AttentionItemID      string
	WorkstreamID         string
	Project              string
	WorkClassID          string
	PRURL                string
	PRNumber             int
	TouchedProposalPaths []string
	BoundaryDiffSummary  string
	BreakingChange       bool
	ProposalPROnly       bool
	WaitingStoryIDs      []string
	Status               AttentionStatus
}

// ValidateBoundaryProposalReview enforces the canonical domain invariants for a
// Stage 1 boundary proposal review record fail-closed.
func ValidateBoundaryProposalReview(rev BoundaryProposalReview) error {
	if strings.TrimSpace(rev.AttentionItemID) == "" && strings.TrimSpace(rev.PRURL) == "" {
		return NewError(ErrCodeValidation, "boundary proposal review requires attention_item_id or pr_url")
	}
	if rev.PRNumber < 0 {
		return NewError(ErrCodeValidation, fmt.Sprintf("boundary proposal review pr_number must be >= 0 (got %d)", rev.PRNumber))
	}
	if rev.Status != "" && !IsValidAttentionStatus(rev.Status) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid attention status %q", rev.Status))
	}
	for _, p := range rev.TouchedProposalPaths {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" || trimmed != p {
			return NewError(ErrCodeValidation, fmt.Sprintf("invalid touched proposal path %q", p))
		}
		if strings.HasPrefix(trimmed, "/") || strings.Contains(trimmed, "\\") {
			return NewError(ErrCodeValidation, fmt.Sprintf("touched proposal path %q must be a clean relative path", p))
		}
		for seg := range strings.SplitSeq(trimmed, "/") {
			if seg == "" || seg == "." || seg == ".." {
				return NewError(ErrCodeValidation, fmt.Sprintf("touched proposal path %q contains invalid segment %q", p, seg))
			}
		}
	}
	return nil
}

// ExtractBoundaryProposalReview extracts generic boundary-proposal metadata
// from an AttentionItem and optional dependent Stage 2 waitingStoryIDs.
// Returns (zero, false) when item carries no boundary proposal evidence.
func ExtractBoundaryProposalReview(item AttentionItem, waitingStoryIDs []string) (BoundaryProposalReview, bool) {
	meta := item.Metadata
	prURL := strings.TrimSpace(metaString(meta, "pr_url"))
	if prURL == "" {
		prURL = strings.TrimSpace(item.URL)
	}
	touched := metaStringSlice(meta, "touched_proposal_paths")
	summary := strings.TrimSpace(metaString(meta, "boundary_diff_summary"))
	breaking := metaBool(meta, "breaking_change")
	proposalPROnly := metaBool(meta, "proposal_pr_only")
	wcID := strings.TrimSpace(metaString(meta, "work_class"))
	prNum := metaInt(meta, "pr_number")

	hasProposalSignal := proposalPROnly ||
		len(touched) > 0 ||
		summary != "" ||
		breaking ||
		item.Kind == AttentionKindArchBoundary
	if !hasProposalSignal {
		return BoundaryProposalReview{}, false
	}

	waiting := normalizeUniqueStrings(waitingStoryIDs)
	if len(waiting) == 0 {
		waiting = normalizeUniqueStrings(metaStringSlice(meta, "waiting_story_ids"))
	}

	return BoundaryProposalReview{
		AttentionItemID:      strings.TrimSpace(item.ID),
		WorkstreamID:         item.WorkstreamID.Normalized().String(),
		Project:              strings.TrimSpace(item.Project),
		WorkClassID:          wcID,
		PRURL:                prURL,
		PRNumber:             prNum,
		TouchedProposalPaths: normalizeUniqueStrings(touched),
		BoundaryDiffSummary:  summary,
		BreakingChange:       breaking,
		ProposalPROnly:       proposalPROnly,
		WaitingStoryIDs:      waiting,
		Status:               item.Status,
	}, true
}

func metaString(meta map[string]any, key string) string {
	if meta == nil {
		return ""
	}
	v, ok := meta[key]
	if !ok || v == nil {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		return ""
	}
	return s
}

func metaBool(meta map[string]any, key string) bool {
	if meta == nil {
		return false
	}
	v, ok := meta[key]
	if !ok || v == nil {
		return false
	}
	switch t := v.(type) {
	case bool:
		return t
	case string:
		return strings.EqualFold(strings.TrimSpace(t), "true")
	default:
		return false
	}
}

func metaInt(meta map[string]any, key string) int {
	if meta == nil {
		return 0
	}
	v, ok := meta[key]
	if !ok || v == nil {
		return 0
	}
	switch t := v.(type) {
	case int:
		return t
	case int64:
		return int(t)
	case float64:
		return int(t)
	case string:
		var n int
		if _, err := fmt.Sscanf(strings.TrimSpace(t), "%d", &n); err == nil {
			return n
		}
	}
	return 0
}

func metaStringSlice(meta map[string]any, key string) []string {
	if meta == nil {
		return nil
	}
	v, ok := meta[key]
	if !ok || v == nil {
		return nil
	}
	switch t := v.(type) {
	case []string:
		return slices.Clone(t)
	case []any:
		out := make([]string, 0, len(t))
		for _, elem := range t {
			if s, ok := elem.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
		return out
	case string:
		return parseEncodedStringList(t)
	}
	return nil
}

// parseEncodedStringList parses either a JSON-formatted string array (e.g.
// `["a/b.proto","c/d.md"]`) or a comma-separated string list without importing
// encoding/json into the transport-free domain package.
func parseEncodedStringList(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
		inner := strings.TrimSpace(trimmed[1 : len(trimmed)-1])
		if inner == "" {
			return nil
		}
		parts := strings.Split(inner, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			item := strings.TrimSpace(p)
			if len(item) >= 2 && item[0] == '"' && item[len(item)-1] == '"' {
				item = strings.ReplaceAll(item[1:len(item)-1], `\"`, `"`)
			}
			item = strings.TrimSpace(item)
			if item != "" {
				out = append(out, item)
			}
		}
		return out
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if item := strings.TrimSpace(p); item != "" {
			out = append(out, item)
		}
	}
	return out
}

func normalizeUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]bool, len(in))
	for _, s := range in {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" || seen[trimmed] {
			continue
		}
		seen[trimmed] = true
		out = append(out, trimmed)
	}
	slices.Sort(out)
	return out
}
