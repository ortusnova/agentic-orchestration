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
