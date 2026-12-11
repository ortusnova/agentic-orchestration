package ops

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"unicode"
)

// WorkClass classifies the safety policy tier an ops workflow runs under.
type WorkClass string

const (
	// WorkClassOpsTriage is strictly read-only diagnosis and correlation.
	WorkClassOpsTriage WorkClass = "ops-triage"
	// WorkClassOpsRepair is bounded dev/VM-verified remediation PR drafting for
	// non-protected code and manifest paths (never prod mutation, never auto-merge).
	WorkClassOpsRepair WorkClass = "ops-repair"
	// WorkClassProdMutation represents direct production cluster or infrastructure
	// mutation and is unconditionally escalated fail-closed to human attention.
	WorkClassProdMutation WorkClass = "prod-mutation"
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

// MandatorySecurityBoundaryPaths returns the hard-blocked security-boundary
// glob patterns that autonomous ops-repair and bounded remediation may NEVER
// mutate or auto-merge without signed human approval (auth, signing,
// NetworkPolicy, cp-egress/quotas, workclasses.*, BOUNDARIES.md, nono, PKI,
// decisions). Patterns are evaluated case-insensitively.
func MandatorySecurityBoundaryPaths() []string {
	return []string{
		// Auth / RBAC / identity
		"**/auth/**",
		"auth/**",
		"**/*auth*.yaml",
		"**/*auth*.yml",
		"**/*auth*.json",
		"control-plane/internal/auth/**",
		"**/rbac/**",
		"rbac/**",
		"**/pomerium/**",
		"**/oidc/**",
		"**/oauth/**",
		"**/jwt/**",
		// Signing / PKI / trust roots / signed decisions
		"**/signing/**",
		"signing/**",
		"**/*signing*",
		"**/allowed_signers",
		"allowed_signers",
		"**/keys.yaml",
		"keys.yaml",
		"**/keys.yml",
		"keys.yml",
		"**/*cosign*",
		"control-plane/internal/pki/**",
		"openspec/decisions/**",
		"decisions/**/decision.json",
		// NetworkPolicy
		"**/*networkpolicy*",
		"**/*network-policy*",
		"**/*network_policy*",
		"**/networkpolicies/**",
		"**/network-policies/**",
		// cp-egress / quotas / nono egress gate
		"control-plane/internal/egress/**",
		"control-plane/cmd/cp-egress/**",
		"control-plane/egress/**",
		"**/cp-egress/**",
		"**/*cp-egress*",
		"**/quotas/**",
		"quotas/**",
		"**/*quota*.yaml",
		"**/*quota*.yml",
		"**/*quota*.json",
		".sortie/egress.yaml",
		".sortie/egress.yml",
		".sortie/forge.yaml",
		".sortie/forge.yml",
		"control-plane/nono/**",
		"**/nono/**",
		"**/nono-*",
		"**/run-nono*",
		// WorkClass policy definitions
		"workclasses.*",
		"**/workclasses.*",
		"**/workclass*.json",
		"**/workclass*.yaml",
		"**/workclass*.yml",
		"control-plane/internal/workclass/**",
		// Canonical repository boundaries contract
		"BOUNDARIES.md",
		"**/BOUNDARIES.md",
	}
}

// DefaultProtectedPaths returns the baseline protected_paths glob patterns that
// autonomous ops-repair workflows may never edit without human intervention.
func DefaultProtectedPaths() []string {
	base := []string{
		"deploy/environments/metal.yml",
		"deploy/environments/metal.yaml",
		"**/environments/metal.yml",
		"**/environments/metal.yaml",
		"deploy/environments/prod*.yml",
		"deploy/environments/prod*.yaml",
		"deploy/environments/*prod*",
		"talos/**",
		"secrets/**",
		"**/secrets/**",
		"**/*secret*.yaml",
		"**/*secret*.yml",
		"**/*secret*.json",
		"cluster/prod/**",
		"clusters/prod/**",
		"flux/prod/**",
		"**/flux-system/**",
		"k8s/prod/**",
		"manifests/prod/**",
		"terraform/prod/**",
		"homelab-estate/**",
		".github/workflows/**",
		".forgejo/workflows/**",
		"**/eso/**",
		"**/cnpg/**",
	}
	return append(base, MandatorySecurityBoundaryPaths()...)
}

// CheckSecurityBoundaries checks paths fail-closed against
// MandatorySecurityBoundaryPaths (case-insensitively). It returns the blocked
// paths and matched boundary rules. Any invalid/traversal path is also blocked.
func CheckSecurityBoundaries(paths []string) (blocked []string, rules []string) {
	boundaries := MandatorySecurityBoundaryPaths()
	for _, raw := range paths {
		clean, err := sanitizeRepoPath(raw)
		if err != nil {
			blocked = append(blocked, raw)
			rules = append(rules, "security_boundary:invalid_path:"+err.Error())
			continue
		}
		lowerClean := strings.ToLower(clean)
		for _, rule := range boundaries {
			ok, merr := matchGlob(strings.ToLower(rule), lowerClean)
			if merr != nil {
				blocked = append(blocked, clean)
				rules = append(rules, "security_boundary:invalid_rule:"+rule)
				break
			}
			if ok {
				blocked = append(blocked, clean)
				rules = append(rules, "security_boundary:"+rule)
				break
			}
		}
	}
	return uniqueSortedStrings(blocked), uniqueSortedStrings(rules)
}

// PathPolicyEvaluator is the concrete fail-closed PolicyEvaluator over
// WorkClass and protected_paths globs.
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
		// cannot weaken auth, signing, NetworkPolicy, cp-egress/quotas,
		// workclasses.*, or BOUNDARIES.md protections.
		rules = append(slices.Clone(rules), MandatorySecurityBoundaryPaths()...)
	}

	checked := make([]string, 0, len(paths))
	blocked := make([]string, 0)
	matched := make([]string, 0)

	for _, raw := range paths {
		clean, err := sanitizeRepoPath(raw)
		if err != nil {
			checked = append(checked, raw)
			blocked = append(blocked, raw)
			matched = append(matched, "invalid_path:"+err.Error())
			continue
		}
		checked = append(checked, clean)
		lowerClean := strings.ToLower(clean)

		var hitRule string
		for _, rule := range rules {
			ok, merr := matchGlob(rule, clean)
			if merr != nil {
				// Fail closed if any protected_paths glob rule is malformed.
				hitRule = "invalid_rule:" + rule
				break
			}
			if !ok {
				// Case-insensitive match so mixed-case security files like
				// NetworkPolicy.yaml or BOUNDARIES.md cannot bypass rules.
				if okCI, errCI := matchGlob(strings.ToLower(rule), lowerClean); errCI == nil && okCI {
					ok = true
				}
			}
			if ok {
				hitRule = rule
				break
			}
		}
		if hitRule != "" {
			blocked = append(blocked, clean)
			matched = append(matched, hitRule)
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

// sanitizeRepoPath normalizes a repository-relative path and rejects absolute
// paths, parent-directory traversals, empty paths, and control/NUL bytes.
func sanitizeRepoPath(raw string) (string, error) {
	for _, r := range raw {
		if r == '\x00' {
			return "", errors.New("null byte in path")
		}
		if r < 0x20 || r == 0x7f {
			return "", errors.New("control character in path")
		}
	}
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	if s == "" {
		return "", errors.New("empty path")
	}
	if strings.HasPrefix(s, "/") {
		return "", errors.New("absolute path")
	}
	// Reject Windows drive-letter style paths (e.g. C:/foo).
	if len(s) >= 2 && s[1] == ':' && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) {
		return "", errors.New("drive-prefixed path")
	}
	for seg := range strings.SplitSeq(s, "/") {
		if seg == ".." {
			return "", errors.New("parent traversal")
		}
	}
	cleaned := path.Clean(s)
	cleaned = strings.TrimPrefix(cleaned, "./")
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", errors.New("escapes repository root")
	}
	return cleaned, nil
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

// matchGlob matches target against pattern using POSIX path semantics with
// support for recursive "**" segments (matching zero or more path segments).
// It returns an error if any segment contains a malformed path.Match pattern.
func matchGlob(pattern, target string) (bool, error) {
	pattern = strings.TrimPrefix(strings.ReplaceAll(strings.TrimSpace(pattern), "\\", "/"), "./")
	target = strings.TrimPrefix(strings.ReplaceAll(strings.TrimSpace(target), "\\", "/"), "./")
	if pattern == "" || target == "" {
		return false, nil
	}
	// Normalize trailing slash on directory prefix patterns like "talos/".
	if strings.HasSuffix(pattern, "/") {
		pattern += "**"
	}
	patSegs := strings.Split(pattern, "/")
	// Validate every non-"**" pattern segment up front so malformed rules
	// always fail closed regardless of whether an earlier segment matched.
	for _, seg := range patSegs {
		if seg == "**" {
			continue
		}
		if _, err := path.Match(seg, ""); err != nil {
			return false, err
		}
	}
	tgtSegs := strings.Split(target, "/")
	return matchSegments(patSegs, tgtSegs), nil
}

func matchSegments(pat, tgt []string) bool {
	// Collapse consecutive "**" segments and match with O(len(pat)*len(tgt)) DP.
	collapsed := make([]string, 0, len(pat))
	for _, seg := range pat {
		if seg == "**" && len(collapsed) > 0 && collapsed[len(collapsed)-1] == "**" {
			continue
		}
		collapsed = append(collapsed, seg)
	}
	m, n := len(collapsed), len(tgt)
	dp := make([][]bool, m+1)
	for i := range dp {
		dp[i] = make([]bool, n+1)
	}
	dp[m][n] = true
	for i := m - 1; i >= 0; i-- {
		if collapsed[i] == "**" {
			dp[i][n] = dp[i+1][n]
		}
	}
	for i := m - 1; i >= 0; i-- {
		for j := n - 1; j >= 0; j-- {
			if collapsed[i] == "**" {
				dp[i][j] = dp[i+1][j] || dp[i][j+1]
				continue
			}
			ok, err := path.Match(collapsed[i], tgt[j])
			if err == nil && ok {
				dp[i][j] = dp[i+1][j+1]
			}
		}
	}
	return dp[0][0]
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
