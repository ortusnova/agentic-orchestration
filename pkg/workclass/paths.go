package workclass

import (
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
)

// Sentinel errors returned by path canonicalization and validation.
var (
	ErrMalformedPath = errors.New("malformed path")
	ErrPathTraversal = errors.New("path traversal")
)

// CanonicalizePath validates and canonicalizes a repository-relative file path.
// It fails closed on empty strings, control characters, backslashes, absolute
// paths, drive prefixes, trailing slashes, and any ".." traversal segment.
func CanonicalizePath(raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) == "" {
		return "", fmt.Errorf("%w: empty path", ErrMalformedPath)
	}
	if hasControlChars(raw) {
		return "", fmt.Errorf("%w: path %q contains control characters", ErrMalformedPath, raw)
	}
	if strings.ContainsRune(raw, '\\') {
		return "", fmt.Errorf("%w: path %q contains backslash separator", ErrMalformedPath, raw)
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%w: absolute path %q is not allowed", ErrMalformedPath, raw)
	}
	if strings.HasSuffix(raw, "/") {
		return "", fmt.Errorf("%w: path %q must not end with '/'", ErrMalformedPath, raw)
	}
	if hasWindowsDrivePrefix(raw) {
		return "", fmt.Errorf("%w: drive-prefixed path %q is not allowed", ErrMalformedPath, raw)
	}
	for seg := range strings.SplitSeq(raw, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: path %q contains '..' segment", ErrPathTraversal, raw)
		}
	}
	clean := path.Clean(raw)
	if clean == "" || clean == "." || clean == ".." ||
		strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
		return "", fmt.Errorf("%w: path %q resolves to %q", ErrPathTraversal, raw, clean)
	}
	return clean, nil
}

func hasWindowsDrivePrefix(s string) bool {
	if len(s) < 2 || s[1] != ':' {
		return false
	}
	c := s[0]
	return ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z')
}

// ValidateGlob validates a protected_paths glob pattern. Patterns use POSIX
// forward-slash segments supporting path.Match wildcards (*, ?, [...]) and
// standalone "**" recursive multi-segment wildcards.
func ValidateGlob(pattern string) error {
	if pattern == "" || strings.TrimSpace(pattern) != pattern {
		return errors.New("glob pattern must be non-empty without leading or trailing whitespace")
	}
	if hasControlChars(pattern) {
		return errors.New("glob pattern contains control characters")
	}
	if strings.ContainsRune(pattern, '\\') {
		return errors.New("glob pattern must use '/' separators, not '\\'")
	}
	if strings.HasPrefix(pattern, "/") || strings.HasSuffix(pattern, "/") {
		return errors.New("glob pattern must be relative without leading or trailing '/'")
	}
	if hasWindowsDrivePrefix(pattern) {
		return errors.New("glob pattern must not include a drive prefix")
	}
	for seg := range strings.SplitSeq(pattern, "/") {
		if seg == "" {
			return errors.New("glob pattern contains empty segment '//'")
		}
		if seg == "." || seg == ".." {
			return fmt.Errorf("glob pattern must not contain %q segment", seg)
		}
		if strings.Contains(seg, "**") {
			if seg != "**" {
				return fmt.Errorf("glob segment %q: '**' must be a standalone path segment", seg)
			}
			continue
		}
		if _, err := path.Match(seg, ""); err != nil {
			return fmt.Errorf("invalid glob segment %q: %w", seg, err)
		}
	}
	return nil
}

// MatchGlob reports whether rawPath matches pattern (case-insensitively). Both
// pattern and rawPath are validated/canonicalized first; any malformed pattern
// or path fails closed with an error. Matching runs in deterministic O(P*N)
// time without regexes.
func MatchGlob(pattern, rawPath string) (bool, error) {
	if err := ValidateGlob(pattern); err != nil {
		return false, err
	}
	clean, err := CanonicalizePath(rawPath)
	if err != nil {
		return false, err
	}
	return matchCanonicalGlob(pattern, clean), nil
}

// MatchAnyProtectedPath canonicalizes rawPath and matches it case-insensitively
// against patterns. Any invalid path or malformed glob fails closed.
func MatchAnyProtectedPath(patterns []string, rawPath string) (pattern, canonicalPath string, matched bool, err error) {
	clean, cerr := CanonicalizePath(rawPath)
	if cerr != nil {
		return "", "", false, cerr
	}
	for _, pat := range patterns {
		if verr := ValidateGlob(pat); verr != nil {
			return pat, clean, true, fmt.Errorf("invalid protected_paths glob %q: %w", pat, verr)
		}
		if matchCanonicalGlob(pat, clean) {
			return pat, clean, true, nil
		}
	}
	return "", clean, false, nil
}

// CheckSecurityBoundaries checks paths fail-closed against
// MandatorySecurityBoundaryPaths (case-insensitively). It returns sorted,
// deduplicated blocked paths and matched boundary rules. Any invalid or
// traversal path is also blocked.
func CheckSecurityBoundaries(paths []string) (blocked, rules []string) {
	boundaries := MandatorySecurityBoundaryPaths()
	for _, raw := range paths {
		clean, err := CanonicalizePath(raw)
		if err != nil {
			blocked = append(blocked, raw)
			rules = append(rules, "security_boundary:invalid_path:"+err.Error())
			continue
		}
		for _, rule := range boundaries {
			if ValidateGlob(rule) != nil {
				blocked = append(blocked, clean)
				rules = append(rules, "security_boundary:invalid_rule:"+rule)
				break
			}
			if matchCanonicalGlob(rule, clean) {
				blocked = append(blocked, clean)
				rules = append(rules, "security_boundary:"+rule)
				break
			}
		}
	}
	return uniqueSortedStrings(blocked), uniqueSortedStrings(rules)
}

// RepoAllowed reports whether repo matches any allowed repository binding in
// allowed (supporting "*" as a wildcard).
func RepoAllowed(repo string, allowed []string) bool {
	for _, a := range allowed {
		if a == "*" || a == repo {
			return true
		}
	}
	return false
}

// matchCanonicalGlob matches an already-validated glob pattern against an
// already-canonicalized relative path case-insensitively in
// O(len(patSegs) * len(pathSegs)) time so mixed-case security files (such as
// NetworkPolicy.yaml or BOUNDARIES.md) cannot bypass rules.
func matchCanonicalGlob(pattern, canonicalPath string) bool {
	if matchCanonicalGlobExact(pattern, canonicalPath) {
		return true
	}
	return matchCanonicalGlobExact(strings.ToLower(pattern), strings.ToLower(canonicalPath))
}

func matchCanonicalGlobExact(pattern, canonicalPath string) bool {
	patSegs := strings.Split(pattern, "/")
	pathSegs := strings.Split(canonicalPath, "/")
	pLen := len(patSegs)
	nLen := len(pathSegs)

	prev := make([]bool, nLen+1)
	curr := make([]bool, nLen+1)
	prev[0] = true

	for i := 1; i <= pLen; i++ {
		clear(curr)
		pat := patSegs[i-1]
		if pat == "**" {
			curr[0] = prev[0]
			for j := 1; j <= nLen; j++ {
				curr[j] = prev[j] || curr[j-1]
			}
		} else {
			for j := 1; j <= nLen; j++ {
				if !prev[j-1] {
					continue
				}
				matched, err := path.Match(pat, pathSegs[j-1])
				if err == nil && matched {
					curr[j] = true
				}
			}
		}
		prev, curr = curr, prev
	}
	return prev[nLen]
}

func uniqueSortedStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := slices.Clone(in)
	slices.Sort(out)
	return slices.Compact(out)
}
