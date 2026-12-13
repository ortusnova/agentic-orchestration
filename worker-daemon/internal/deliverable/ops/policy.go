package ops

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// WorkClass classifies the safety policy tier an ops workflow runs under.
type WorkClass string

const (
	// WorkClassOpsTriage is strictly read-only diagnosis and correlation.
	WorkClassOpsTriage WorkClass = workclass.PresetOpsTriage
	// WorkClassOpsRepair is bounded dev/VM-verified remediation PR drafting for
	// non-protected code and manifest paths (never prod mutation, never auto-merge).
	WorkClassOpsRepair WorkClass = workclass.PresetOpsRepair
	// WorkClassProdMutation represents direct production cluster or infrastructure
	// mutation and is unconditionally escalated fail-closed to human attention.
	WorkClassProdMutation WorkClass = workclass.WorkClassProdMutation
)

// PathCheckResult is the verdict returned by PolicyEvaluator.CheckPaths.
type PathCheckResult struct {
	Allowed      bool      `json:"allowed"`
	WorkClass    WorkClass `json:"work_class"`
	CheckedPaths []string  `json:"checked_paths,omitempty"`
	BlockedPaths []string  `json:"blocked_paths,omitempty"`
	MatchedRules []string  `json:"matched_rules,omitempty"`
	Reason       string    `json:"reason,omitempty"`
}

// PolicyEvaluator enforces WorkClass path and mutation safety rails before
// any repair workstream spawns or opens a pull request.
type PolicyEvaluator interface {
	CheckPaths(ctx context.Context, class WorkClass, paths []string) (PathCheckResult, error)
}

// MandatorySecurityBoundaryPaths returns the canonical hard-blocked
// security-boundary glob patterns from pkg/workclass.
func MandatorySecurityBoundaryPaths() []string {
	return workclass.MandatorySecurityBoundaryPaths()
}

// DefaultProtectedPaths returns the canonical deployment-agnostic baseline
// protected_paths glob patterns from pkg/workclass.
func DefaultProtectedPaths() []string {
	return workclass.DefaultOpsProtectedPaths()
}

// CheckSecurityBoundaries checks paths fail-closed against
// workclass.MandatorySecurityBoundaryPaths (case-insensitively).
func CheckSecurityBoundaries(paths []string) (blocked, rules []string) {
	return workclass.CheckSecurityBoundaries(paths)
}

// PathPolicyEvaluator is the concrete fail-closed PolicyEvaluator over
// WorkClass and protected_paths globs backed by pkg/workclass.
type PathPolicyEvaluator struct {
	// ProtectedPaths lists glob patterns (supporting * and **) that ops-repair
	// must never modify autonomously. When empty, DefaultProtectedPaths is used.
	ProtectedPaths []string
	// AllowedPrefixes optionally restricts ops-repair to paths under one of
	// these repository-relative prefixes.
	AllowedPrefixes []string
}

// DefaultPolicyEvaluator constructs a PathPolicyEvaluator with
// DefaultProtectedPaths plus any additional operator-supplied protected globs.
func DefaultPolicyEvaluator(extraProtected ...string) *PathPolicyEvaluator {
	patterns := DefaultProtectedPaths()
	for _, p := range extraProtected {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			patterns = append(patterns, trimmed)
		}
	}
	return &PathPolicyEvaluator{ProtectedPaths: patterns}
}

// CheckPaths evaluates whether class is permitted to edit every path in paths.
// It fails closed on unknown work classes, prod mutations, ops-triage writes,
// empty path sets, traversal/absolute paths, or any protected_paths match.
func (e *PathPolicyEvaluator) CheckPaths(ctx context.Context, class WorkClass, paths []string) (PathCheckResult, error) {
	if err := ctx.Err(); err != nil {
		return PathCheckResult{}, err
	}
	if e == nil {
		return PathCheckResult{
			Allowed:   false,
			WorkClass: class,
			Reason:    "policy evaluator is nil (fail-closed)",
		}, nil
	}
	switch class {
	case WorkClassProdMutation:
		return PathCheckResult{
			Allowed:      false,
			WorkClass:    class,
			CheckedPaths: slices.Clone(paths),
			BlockedPaths: slices.Clone(paths),
			MatchedRules: []string{"work_class:prod-mutation"},
			Reason:       "direct production cluster mutation is forbidden for autonomous ops",
		}, nil
	case WorkClassOpsTriage:
		if len(paths) == 0 {
			return PathCheckResult{
				Allowed:   true,
				WorkClass: class,
				Reason:    "ops-triage is read-only with zero mutated paths",
			}, nil
		}
		return PathCheckResult{
			Allowed:      false,
			WorkClass:    class,
			CheckedPaths: slices.Clone(paths),
			BlockedPaths: slices.Clone(paths),
			MatchedRules: []string{"work_class:ops-triage-readonly"},
			Reason:       "ops-triage is strictly read-only and may not mutate paths",
		}, nil
	case WorkClassOpsRepair:
	default:
		return PathCheckResult{
			Allowed:      false,
			WorkClass:    class,
			CheckedPaths: slices.Clone(paths),
			BlockedPaths: slices.Clone(paths),
			MatchedRules: []string{"work_class:unknown"},
			Reason:       fmt.Sprintf("unknown work class %q (fail-closed)", class),
		}, nil
	}

	if len(paths) == 0 {
		return PathCheckResult{
			Allowed:      false,
			WorkClass:    class,
			MatchedRules: []string{"empty_target_paths"},
			Reason:       "ops-repair requires at least one validated non-protected path",
		}, nil
	}

	rules := e.ProtectedPaths
	if len(rules) == 0 {
		rules = DefaultProtectedPaths()
	} else {
		// Always append mandatory security boundaries fail-closed so callers
		// cannot weaken auth, signing, NetworkPolicy, cp-egress/ao-control,
		// pkg/workclass, pkg/openspec, .ael, workclasses.*, or BOUNDARIES.md.
		rules = append(slices.Clone(rules), workclass.MandatorySecurityBoundaryPaths()...)
	}

	checked := make([]string, 0, len(paths))
	blocked := make([]string, 0)
	matched := make([]string, 0)

	for _, raw := range paths {
		pat, clean, hit, err := workclass.MatchAnyProtectedPath(rules, raw)
		if err != nil {
			if pat != "" {
				// Malformed protected_paths glob rule fails closed.
				checked = append(checked, clean)
				blocked = append(blocked, clean)
				matched = append(matched, "invalid_rule:"+pat)
				continue
			}
			checked = append(checked, raw)
			blocked = append(blocked, raw)
			matched = append(matched, "invalid_path:"+err.Error())
			continue
		}
		checked = append(checked, clean)
		if hit {
			blocked = append(blocked, clean)
			matched = append(matched, pat)
			continue
		}
		if len(e.AllowedPrefixes) > 0 && !matchesAnyPrefix(clean, e.AllowedPrefixes) {
			blocked = append(blocked, clean)
			matched = append(matched, "outside_allowed_prefixes")
		}
	}

	if len(blocked) > 0 {
		blocked = uniqueSortedStrings(blocked)
		matched = uniqueSortedStrings(matched)
		return PathCheckResult{
			Allowed:      false,
			WorkClass:    class,
			CheckedPaths: checked,
			BlockedPaths: blocked,
			MatchedRules: matched,
			Reason:       fmt.Sprintf("path(s) %s blocked by protected_paths policy (%s)", strings.Join(blocked, ", "), strings.Join(matched, ", ")),
		}, nil
	}
	return PathCheckResult{
		Allowed:      true,
		WorkClass:    class,
		CheckedPaths: checked,
		Reason:       "all paths allowed for bounded ops-repair",
	}, nil
}

func matchesAnyPrefix(clean string, prefixes []string) bool {
	for _, p := range prefixes {
		p = strings.Trim(strings.ReplaceAll(strings.TrimSpace(p), "\\", "/"), "/")
		if p == "" {
			continue
		}
		if clean == p || strings.HasPrefix(clean, p+"/") {
			return true
		}
	}
	return false
}

// ErrMutatingToolForbidden is returned when a read-only ops-triage workflow
// attempts to invoke a mutating or non-read-only MCP tool.
var ErrMutatingToolForbidden = errors.New("ops: mutating MCP tool forbidden in read-only ops-triage")

var (
	readOnlyToolPrefixes = []string{
		"get_", "list_", "query_", "search_", "describe_", "read_",
		"show_", "inspect_", "fetch_", "logs_", "traces_", "alerts_",
		"events_", "commits_", "diff_", "status_", "metrics_",
	}
	mutatingToolWords = map[string]struct{}{
		"apply": {}, "patch": {}, "delete": {}, "remove": {}, "create": {},
		"update": {}, "replace": {}, "scale": {}, "restart": {}, "rollout": {},
		"cordon": {}, "uncordon": {}, "drain": {}, "taint": {}, "exec": {},
		"write": {}, "put": {}, "post": {}, "mutate": {}, "merge": {},
		"prune": {}, "suspend": {}, "resume": {}, "reconcile": {},
		"annotate": {}, "label": {}, "set": {}, "edit": {}, "deploy": {},
	}
)

// CheckReadOnlyTool enforces fail-closed read-only MCP tool gating for
// ops-triage: a tool is permitted only if it carries an explicit read-only
// prefix and contains no mutating verb segment.
func CheckReadOnlyTool(toolName string) error {
	trimmed := strings.TrimSpace(toolName)
	if trimmed == "" {
		return fmt.Errorf("%w: empty tool name", ErrMutatingToolForbidden)
	}
	for _, w := range splitToolWords(trimmed) {
		if _, bad := mutatingToolWords[w]; bad {
			return fmt.Errorf("%w: %q", ErrMutatingToolForbidden, toolName)
		}
	}
	name := strings.ToLower(trimmed)
	for _, prefix := range readOnlyToolPrefixes {
		if strings.HasPrefix(name, prefix) {
			return nil
		}
	}
	return fmt.Errorf("%w: %q is not an allowlisted read-only tool", ErrMutatingToolForbidden, toolName)
}

func splitToolWords(name string) []string {
	var words []string
	var cur strings.Builder
	var prev rune
	flush := func() {
		if cur.Len() > 0 {
			words = append(words, strings.ToLower(cur.String()))
			cur.Reset()
		}
	}
	for _, r := range name {
		if r == '_' || r == '-' || r == '.' || r == '/' || r == ':' || r == ' ' {
			flush()
			prev = 0
			continue
		}
		if prev != 0 && unicode.IsLower(prev) && unicode.IsUpper(r) {
			flush()
		}
		cur.WriteRune(r)
		prev = r
	}
	flush()
	return words
}
