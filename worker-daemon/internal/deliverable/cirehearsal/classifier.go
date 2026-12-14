package cirehearsal

import (
	"fmt"
	"path"
	"slices"
	"strings"
)

// PathClassification is the defense-in-depth worker-side classification of
// changed PR file paths.
type PathClassification struct {
	NeedsRehearsal bool
	Reason         string
	Summary        string
	RuntimeFiles   []string
	DocsOnlyFiles  []string
}

// ClassifyChangedPaths classifies PR changed file paths fail-closed on the
// worker as defense-in-depth alongside the control-plane classifier:
//   - Empty path list -> NeedsRehearsal=true (fail closed; never skip).
//   - Docs/specs-only (*.md, docs/**, specs/**, openspec/**, LICENSE, .gitignore) -> NeedsRehearsal=false.
//   - Any runtime, workflow (.github/**), architecture (.ael/**), manifest, code,
//     or malformed/traversal path -> NeedsRehearsal=true.
func ClassifyChangedPaths(paths []string) PathClassification {
	if len(paths) == 0 {
		return PathClassification{
			NeedsRehearsal: true,
			Reason:         "empty_changed_files_fail_closed",
			Summary:        "Changed-file list is empty; failing closed and running warm-vm rehearsal.",
		}
	}

	var runtimeFiles []string
	var docsFiles []string
	seenRuntime := make(map[string]struct{})
	seenDocs := make(map[string]struct{})

	for _, raw := range paths {
		if isDocsOrSpecPath(raw) {
			clean := strings.TrimPrefix(path.Clean(strings.TrimSpace(raw)), "./")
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
		return PathClassification{
			NeedsRehearsal: true,
			Reason:         "runtime_files_changed",
			Summary:        fmt.Sprintf("%d runtime/infrastructure file(s) changed; warm-vm rehearsal required.", len(runtimeFiles)),
			RuntimeFiles:   runtimeFiles,
			DocsOnlyFiles:  docsFiles,
		}
	}

	return PathClassification{
		NeedsRehearsal: false,
		Reason:         "docs_or_specs_only",
		Summary:        fmt.Sprintf("Only docs/specs files changed (%d file(s)); warm-vm rehearsal skipped.", len(docsFiles)),
		DocsOnlyFiles:  docsFiles,
	}
}

func isDocsOrSpecPath(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) || strings.ContainsAny(trimmed, "\r\n") {
		return false
	}
	if strings.ContainsRune(trimmed, '\\') || strings.HasPrefix(trimmed, "/") {
		return false
	}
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
	if strings.HasPrefix(lower, ".github/") || strings.HasPrefix(lower, ".ael/") {
		return false
	}
	if strings.HasPrefix(lower, "docs/") ||
		strings.HasPrefix(lower, "specs/") ||
		strings.HasPrefix(lower, "openspec/") {
		return true
	}
	if !strings.Contains(lower, "/") {
		switch lower {
		case "license", "license.md", "license.txt", "copying", "notice",
			".gitignore", ".gitattributes", ".editorconfig":
			return true
		}
	}
	switch path.Ext(lower) {
	case ".md", ".markdown", ".mdx", ".txt", ".rst", ".adoc":
		return true
	}
	return false
}
