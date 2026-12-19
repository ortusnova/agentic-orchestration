package cirehearsal

import (
	"fmt"
	"path"
	"slices"
	"strings"
)

// ClassifyChangedFiles evaluates PR changed files fail-closed:
//   - An empty file list fails closed (NeedsRehearsal: true) so truncated or
//     missing metadata never silently bypasses warm-vm verification.
//   - Both Filename and PreviousFilename (for renames) are inspected so moving
//     a runtime file into docs/ or out of docs/ triggers rehearsal.
//   - Only pure documentation/spec/repo-hygiene paths (*.md, docs/**, specs/**,
//     openspec/**, LICENSE, .gitignore, etc.) skip rehearsal.
//   - Any runtime, infrastructure, manifest, code, workflow, .ael/**, or
//     malformed/traversal path returns NeedsRehearsal: true.
func ClassifyChangedFiles(files []ChangedFile) Classification {
	if len(files) == 0 {
		return Classification{
			NeedsRehearsal: true,
			Reason:         "empty_changed_files_fail_closed",
			Summary:        "PR changed-file list is empty; failing closed and requiring warm-vm rehearsal.",
		}
	}

	paths := make([]string, 0, len(files))
	for _, f := range files {
		paths = append(paths, f.Filename)
		if prev := strings.TrimSpace(f.PreviousFilename); prev != "" {
			paths = append(paths, prev)
		}
	}
	return ClassifyPaths(paths)
}

// ClassifyChangedFilesWithBoundary evaluates PR changed files fail-closed with
// optional deployment-configured per-repo BoundaryPaths globs:
//   - Empty changed-file list ALWAYS fails closed (NeedsRehearsal: true).
//   - If ALL files are docs/specs-only, skips rehearsal (reason: docs_or_specs_only).
//   - When boundaryPaths is empty, behaves identically to ClassifyChangedFiles
//     (fail-closed: all non-docs files require rehearsal).
//   - When boundaryPaths is non-empty, non-docs files (including rename sources
//     PreviousFilename) are matched against boundaryPaths globs; any malformed
//     or traversal path fails closed (NeedsRehearsal: true); if zero non-docs
//     files touch any boundary path, skips warm-vm cleanly
//     (reason: outside_boundary_paths).
func ClassifyChangedFilesWithBoundary(files []ChangedFile, boundaryPaths []string) Classification {
	if len(files) == 0 {
		return Classification{
			NeedsRehearsal: true,
			Reason:         "empty_changed_files_fail_closed",
			Summary:        "PR changed-file list is empty; failing closed and requiring warm-vm rehearsal.",
		}
	}
	paths := make([]string, 0, len(files))
	for _, f := range files {
		paths = append(paths, f.Filename)
		if prev := strings.TrimSpace(f.PreviousFilename); prev != "" {
			paths = append(paths, prev)
		}
	}
	return ClassifyPathsWithBoundary(paths, boundaryPaths)
}

// ClassifyPathsWithBoundary classifies raw repository-relative paths fail-closed
// against optional deployment-configured BoundaryPaths globs.
func ClassifyPathsWithBoundary(paths []string, boundaryPaths []string) Classification {
	base := ClassifyPaths(paths)
	if !base.NeedsRehearsal || len(boundaryPaths) == 0 {
		return base
	}

	expanded := expandBoundaryPatterns(boundaryPaths)
	var matched []string
	var nonBoundary []string
	for _, raw := range base.RuntimeFiles {
		cleaned, ok := cleanRepoRelPath(raw)
		if !ok {
			// Malformed, absolute, or traversal paths ALWAYS fail closed.
			matched = append(matched, raw)
			continue
		}
		if matchesAnyBoundary(cleaned, expanded) {
			matched = append(matched, cleaned)
		} else {
			nonBoundary = append(nonBoundary, cleaned)
		}
	}
	slices.Sort(matched)
	slices.Sort(nonBoundary)

	if len(matched) > 0 {
		return Classification{
			NeedsRehearsal: true,
			Reason:         "boundary_paths_changed",
			Summary:        fmt.Sprintf("%d boundary file(s) changed; warm-vm rehearsal required.", len(matched)),
			RuntimeFiles:   matched,
			DocsOnlyFiles:  base.DocsOnlyFiles,
		}
	}

	return Classification{
		NeedsRehearsal: false,
		Reason:         "outside_boundary_paths",
		Summary:        fmt.Sprintf("No configured boundary paths changed (%d non-boundary file(s)); warm-vm skipped (covered by Portable E2E (kind)).", len(nonBoundary)),
		RuntimeFiles:   nonBoundary,
		DocsOnlyFiles:  base.DocsOnlyFiles,
	}
}

func cleanRepoRelPath(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) || strings.ContainsAny(trimmed, "\r\n") {
		return "", false
	}
	if strings.ContainsRune(trimmed, '\\') || strings.HasPrefix(trimmed, "/") {
		return "", false
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == ".." {
			return "", false
		}
	}
	cleaned := strings.TrimPrefix(path.Clean(trimmed), "./")
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", false
	}
	return cleaned, true
}

// expandBoundaryPatterns expands single-level brace groups such as
// "worker-daemon/internal/{config,daemon}/**" into flat glob patterns.
func expandBoundaryPatterns(patterns []string) []string {
	var out []string
	for _, raw := range patterns {
		p := strings.TrimPrefix(strings.TrimSpace(raw), "./")
		p = strings.TrimPrefix(p, "/")
		if p == "" {
			continue
		}
		out = append(out, expandSingleBrace(p)...)
	}
	return out
}

func expandSingleBrace(pattern string) []string {
	openIdx := strings.IndexByte(pattern, '{')
	if openIdx < 0 {
		return []string{pattern}
	}
	closeIdx := strings.IndexByte(pattern[openIdx:], '}')
	if closeIdx < 0 {
		return []string{pattern}
	}
	closeIdx += openIdx
	prefix := pattern[:openIdx]
	suffix := pattern[closeIdx+1:]
	var expanded []string
	for opt := range strings.SplitSeq(pattern[openIdx+1:closeIdx], ",") {
		expanded = append(expanded, expandSingleBrace(prefix+strings.TrimSpace(opt)+suffix)...)
	}
	return expanded
}

func matchesAnyBoundary(cleanedPath string, patterns []string) bool {
	for _, pat := range patterns {
		if matchGlobSegments(strings.Split(pat, "/"), strings.Split(cleanedPath, "/")) {
			return true
		}
	}
	return false
}

func matchGlobSegments(patSegs, pathSegs []string) bool {
	for len(patSegs) > 0 {
		p := patSegs[0]
		if p == "**" {
			// "**" matches zero or more path segments.
			rest := patSegs[1:]
			if len(rest) == 0 {
				return true
			}
			for i := 0; i <= len(pathSegs); i++ {
				if matchGlobSegments(rest, pathSegs[i:]) {
					return true
				}
			}
			return false
		}
		if len(pathSegs) == 0 {
			return false
		}
		ok, err := path.Match(p, pathSegs[0])
		if err != nil || !ok {
			return false
		}
		patSegs = patSegs[1:]
		pathSegs = pathSegs[1:]
	}
	return len(pathSegs) == 0
}

// ClassifyPaths classifies raw repository-relative file paths fail-closed.
func ClassifyPaths(paths []string) Classification {
	if len(paths) == 0 {
		return Classification{
			NeedsRehearsal: true,
			Reason:         "empty_changed_files_fail_closed",
			Summary:        "PR changed-file list is empty; failing closed and requiring warm-vm rehearsal.",
		}
	}

	var runtimeFiles []string
	var docsFiles []string
	seenRuntime := make(map[string]struct{})
	seenDocs := make(map[string]struct{})

	for _, raw := range paths {
		if isDocsOrSpecPath(raw) {
			clean := strings.TrimPrefix(path.Clean(strings.ReplaceAll(strings.TrimSpace(raw), "\\", "/")), "./")
			if _, ok := seenDocs[clean]; !ok {
				seenDocs[clean] = struct{}{}
				docsFiles = append(docsFiles, clean)
			}
			continue
		}
		key := strings.TrimSpace(raw)
		if key == "" {
			key = "<empty-path>"
		}
		if _, ok := seenRuntime[key]; !ok {
			seenRuntime[key] = struct{}{}
			runtimeFiles = append(runtimeFiles, key)
		}
	}

	slices.Sort(runtimeFiles)
	slices.Sort(docsFiles)

	if len(runtimeFiles) > 0 {
		return Classification{
			NeedsRehearsal: true,
			Reason:         "runtime_files_changed",
			Summary:        fmt.Sprintf("%d runtime/infrastructure file(s) changed; warm-vm rehearsal required.", len(runtimeFiles)),
			RuntimeFiles:   runtimeFiles,
			DocsOnlyFiles:  docsFiles,
		}
	}

	return Classification{
		NeedsRehearsal: false,
		Reason:         "docs_or_specs_only",
		Summary:        fmt.Sprintf("Only docs/specs files changed (%d file(s)); warm-vm rehearsal skipped.", len(docsFiles)),
		DocsOnlyFiles:  docsFiles,
	}
}

func isDocsOrSpecPath(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false
	}
	if strings.ContainsRune(trimmed, 0) || strings.ContainsAny(trimmed, "\r\n") {
		return false
	}
	// Reject backslashes and absolute paths fail-closed.
	if strings.ContainsRune(trimmed, '\\') || strings.HasPrefix(trimmed, "/") {
		return false
	}
	// Reject any path traversal segment fail-closed.
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == ".." {
			return false
		}
	}
	cleaned := strings.TrimPrefix(path.Clean(trimmed), "./")
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return false
	}

	lower := strings.ToLower(cleaned)

	// Governance, CI workflow, and architecture guardrail trees are NEVER docs-only.
	if strings.HasPrefix(lower, ".github/") || strings.HasPrefix(lower, ".ael/") {
		return false
	}

	// Documentation and OpenSpec directories.
	if strings.HasPrefix(lower, "docs/") ||
		strings.HasPrefix(lower, "specs/") ||
		strings.HasPrefix(lower, "openspec/") {
		return true
	}

	// Root-level repo hygiene and license files.
	if !strings.Contains(lower, "/") {
		switch lower {
		case "license", "license.md", "license.txt", "copying", "notice",
			".gitignore", ".gitattributes", ".editorconfig":
			return true
		}
	}

	// Pure documentation extensions anywhere outside forbidden governance trees.
	switch path.Ext(lower) {
	case ".md", ".markdown", ".mdx", ".txt", ".rst", ".adoc":
		return true
	}

	return false
}
