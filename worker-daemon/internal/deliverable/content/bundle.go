package content

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	draftSubdirName  = "draft"
	bundleSubdirName = "bundle"
	manifestFileName = "manifest.json"
)

// ComputeFileSHA256 returns the lowercase hex SHA-256 digest of data.
func ComputeFileSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// ComputeManifestEntries validates, normalizes, sorts, and hashes draft files,
// returning deterministic manifest entries and a sorted copy of the files.
func ComputeManifestEntries(files []DraftFile) ([]ManifestFileEntry, []DraftFile, error) {
	if len(files) == 0 {
		return nil, nil, errors.New("content: draft must contain at least one file")
	}
	seen := make(map[string]struct{}, len(files))
	normalized := make([]DraftFile, 0, len(files))
	for _, f := range files {
		cleanPath, err := validateDraftPath(f.Path)
		if err != nil {
			return nil, nil, fmt.Errorf("content: invalid draft file path: %w", err)
		}
		if _, dup := seen[cleanPath]; dup {
			return nil, nil, fmt.Errorf("content: duplicate draft file path %q", cleanPath)
		}
		seen[cleanPath] = struct{}{}
		normalized = append(normalized, DraftFile{
			Path:        cleanPath,
			ContentType: strings.TrimSpace(f.ContentType),
			Content:     bytes.Clone(f.Content),
		})
	}
	slices.SortFunc(normalized, func(a, b DraftFile) int {
		return cmp.Compare(a.Path, b.Path)
	})

	entries := make([]ManifestFileEntry, len(normalized))
	for i, f := range normalized {
		entries[i] = ManifestFileEntry{
			Path:        f.Path,
			SHA256:      ComputeFileSHA256(f.Content),
			SizeBytes:   int64(len(f.Content)),
			ContentType: f.ContentType,
		}
	}
	return entries, normalized, nil
}

// ComputeDraftSHA256 computes a deterministic canonical SHA-256 digest over a
// set of draft files (covering every normalized relative path, per-file SHA-256,
// and byte length). Changing any byte, renaming a file, or adding/removing a
// file changes the resulting draft_sha256.
func ComputeDraftSHA256(files []DraftFile) (string, error) {
	entries, _, err := ComputeManifestEntries(files)
	if err != nil {
		return "", err
	}
	return computeDigestFromEntries(entries), nil
}

func computeDigestFromEntries(entries []ManifestFileEntry) string {
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b ManifestFileEntry) int {
		return cmp.Compare(a.Path, b.Path)
	})
	h := sha256.New()
	for _, e := range sorted {
		_, _ = h.Write([]byte(e.Path))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(e.SHA256))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(strconv.FormatInt(e.SizeBytes, 10)))
		_, _ = h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ensureContainedDir verifies that target lies inside root (when root != "")
// and resolves both to absolute paths.
func ensureContainedDir(root, target string) (string, error) {
	if strings.TrimSpace(target) == "" {
		return "", errors.New("content: workspace directory is empty")
	}
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return "", fmt.Errorf("content: resolve directory %q: %w", target, err)
	}
	if strings.TrimSpace(root) == "" {
		return absTarget, nil
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("content: resolve root %q: %w", root, err)
	}
	rel, err := filepath.Rel(absRoot, absTarget)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("content: directory %q escapes configured root", target)
	}
	return absTarget, nil
}

// writeDraftFiles replaces <wsDir>/draft with the normalized draft files using
// os.OpenRoot so no file write can escape the workspace directory.
func writeDraftFiles(wsDir string, files []DraftFile) error {
	draftDir := filepath.Join(wsDir, draftSubdirName)
	if err := os.RemoveAll(draftDir); err != nil {
		return fmt.Errorf("content: reset draft directory: %w", err)
	}
	if err := os.MkdirAll(draftDir, 0o700); err != nil {
		return fmt.Errorf("content: create draft directory: %w", err)
	}
	root, err := os.OpenRoot(draftDir)
	if err != nil {
		return fmt.Errorf("content: open draft root: %w", err)
	}
	defer func() { _ = root.Close() }()

	for _, f := range files {
		if err := writeFileInRoot(root, f.Path, f.Content); err != nil {
			return err
		}
	}
	return nil
}

// writeStageArtifact writes a JSON metadata artifact (e.g. research.json,
// review.json) directly inside wsDir via os.OpenRoot.
func writeStageArtifact(wsDir, name string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("content: encode %s: %w", name, err)
	}
	root, err := os.OpenRoot(wsDir)
	if err != nil {
		return fmt.Errorf("content: open workspace root: %w", err)
	}
	defer func() { _ = root.Close() }()
	return writeFileInRoot(root, name, data)
}

// readAndVerifyDraftFiles reads every file inside <wsDir>/draft without
// following symlinks, recomputes live per-file and aggregate SHA-256 digests,
// and verifies they match expectedEntries and expectedDraftSHA exactly.
func readAndVerifyDraftFiles(wsDir string, expectedEntries []ManifestFileEntry, expectedDraftSHA string) ([]DraftFile, []ManifestFileEntry, string, error) {
	if len(expectedEntries) == 0 || strings.TrimSpace(expectedDraftSHA) == "" {
		return nil, nil, "", fmt.Errorf("%w: missing expected draft file metadata or draft_sha256", ErrDraftTampered)
	}
	draftDir := filepath.Join(wsDir, draftSubdirName)
	root, err := os.OpenRoot(draftDir)
	if err != nil {
		return nil, nil, "", fmt.Errorf("%w: open draft directory: %w", ErrDraftTampered, err)
	}
	defer func() { _ = root.Close() }()

	// Map expected content types by path so rebuilt DraftFiles retain metadata.
	expectedByPath := make(map[string]ManifestFileEntry, len(expectedEntries))
	for _, e := range expectedEntries {
		cleanPath, verr := validateDraftPath(e.Path)
		if verr != nil {
			return nil, nil, "", fmt.Errorf("%w: invalid expected path %q: %w", ErrDraftTampered, e.Path, verr)
		}
		if _, dup := expectedByPath[cleanPath]; dup {
			return nil, nil, "", fmt.Errorf("%w: duplicate expected path %q", ErrDraftTampered, cleanPath)
		}
		e.Path = cleanPath
		expectedByPath[cleanPath] = e
	}

	// Collect all actual files inside <wsDir>/draft recursively, rejecting symlinks.
	actualPaths, err := walkRootFiles(root, "")
	if err != nil {
		return nil, nil, "", fmt.Errorf("%w: inspect draft files: %w", ErrDraftTampered, err)
	}
	if len(actualPaths) == 0 {
		return nil, nil, "", fmt.Errorf("%w: draft directory contains no files", ErrDraftTampered)
	}

	files := make([]DraftFile, 0, len(actualPaths))
	for _, relPath := range actualPaths {
		if _, err := validateDraftPath(relPath); err != nil {
			return nil, nil, "", fmt.Errorf("%w: unexpected draft path %q: %w", ErrDraftTampered, relPath, err)
		}
		data, err := readRegularFileInRoot(root, relPath)
		if err != nil {
			return nil, nil, "", fmt.Errorf("%w: read draft file %q: %w", ErrDraftTampered, relPath, err)
		}
		ct := ""
		if exp, ok := expectedByPath[relPath]; ok {
			ct = exp.ContentType
		}
		files = append(files, DraftFile{
			Path:        relPath,
			ContentType: ct,
			Content:     data,
		})
	}

	liveEntries, sortedFiles, err := ComputeManifestEntries(files)
	if err != nil {
		return nil, nil, "", fmt.Errorf("%w: %w", ErrDraftTampered, err)
	}
	liveSHA := computeDigestFromEntries(liveEntries)

	// Verify exact file set (detects missing or injected extra files).
	if len(liveEntries) != len(expectedByPath) {
		return sortedFiles, liveEntries, liveSHA, fmt.Errorf("%w: draft file count changed (live=%d, expected=%d)", ErrDraftTampered, len(liveEntries), len(expectedByPath))
	}
	for _, entry := range liveEntries {
		exp, ok := expectedByPath[entry.Path]
		if !ok {
			return sortedFiles, liveEntries, liveSHA, fmt.Errorf("%w: unexpected draft file %q", ErrDraftTampered, entry.Path)
		}
		if entry.SHA256 != exp.SHA256 || entry.SizeBytes != exp.SizeBytes {
			return sortedFiles, liveEntries, liveSHA, fmt.Errorf("%w: file %q changed (live sha256=%s size=%d, expected sha256=%s size=%d)",
				ErrDraftTampered, entry.Path, entry.SHA256, entry.SizeBytes, exp.SHA256, exp.SizeBytes)
		}
	}
	if liveSHA != expectedDraftSHA {
		return sortedFiles, liveEntries, liveSHA, fmt.Errorf("%w: live draft_sha256 %s does not match expected %s", ErrDraftTampered, liveSHA, expectedDraftSHA)
	}
	return sortedFiles, liveEntries, liveSHA, nil
}

// emitArtifactBundle writes the verified in-memory draft files and manifest.json
// into bundleDir and returns the manifest path and manifest SHA-256.
func emitArtifactBundle(bundleDir string, manifest BundleManifest, files []DraftFile) (string, string, error) {
	if err := os.RemoveAll(bundleDir); err != nil {
		return "", "", fmt.Errorf("content: reset bundle directory: %w", err)
	}
	if err := os.MkdirAll(bundleDir, 0o700); err != nil {
		return "", "", fmt.Errorf("content: create bundle directory: %w", err)
	}
	root, err := os.OpenRoot(bundleDir)
	if err != nil {
		return "", "", fmt.Errorf("content: open bundle root: %w", err)
	}
	defer func() { _ = root.Close() }()

	for _, f := range files {
		if err := writeFileInRoot(root, f.Path, f.Content); err != nil {
			return "", "", fmt.Errorf("content: write bundle file %q: %w", f.Path, err)
		}
	}

	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return "", "", fmt.Errorf("content: marshal manifest.json: %w", err)
	}
	manifestBytes = append(manifestBytes, '\n')
	if err := writeFileInRoot(root, manifestFileName, manifestBytes); err != nil {
		return "", "", fmt.Errorf("content: write manifest.json: %w", err)
	}

	manifestPath := filepath.Join(bundleDir, manifestFileName)
	return manifestPath, ComputeFileSHA256(manifestBytes), nil
}

// VerifyArtifactBundle reads manifest.json from bundleDir and verifies every
// draft file's existence, regular-file status, byte size, SHA-256 checksum,
// absence of extra files, aggregate draft_sha256, and approval SHA match.
func VerifyArtifactBundle(bundleDir string) (BundleManifest, error) {
	root, err := os.OpenRoot(bundleDir)
	if err != nil {
		return BundleManifest{}, fmt.Errorf("%w: open bundle dir: %w", ErrBundleCorrupt, err)
	}
	defer func() { _ = root.Close() }()

	manifestBytes, err := readRegularFileInRoot(root, manifestFileName)
	if err != nil {
		return BundleManifest{}, fmt.Errorf("%w: read manifest.json: %w", ErrBundleCorrupt, err)
	}
	var manifest BundleManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return BundleManifest{}, fmt.Errorf("%w: decode manifest.json: %w", ErrBundleCorrupt, err)
	}
	if manifest.SchemaVersion != BundleSchemaVersion {
		return BundleManifest{}, fmt.Errorf("%w: unsupported schema_version %q", ErrBundleCorrupt, manifest.SchemaVersion)
	}
	if len(manifest.Files) == 0 {
		return BundleManifest{}, fmt.Errorf("%w: manifest lists zero files", ErrBundleCorrupt)
	}
	if strings.TrimSpace(manifest.DraftSHA256) == "" {
		return BundleManifest{}, fmt.Errorf("%w: manifest draft_sha256 is empty", ErrBundleCorrupt)
	}
	if strings.TrimSpace(manifest.Approval.ApprovedBy) == "" {
		return BundleManifest{}, fmt.Errorf("%w: manifest approval is missing approved_by", ErrBundleCorrupt)
	}
	if manifest.Approval.DraftSHA256 != manifest.DraftSHA256 {
		return BundleManifest{}, fmt.Errorf("%w: manifest approval draft_sha256 %s differs from manifest draft_sha256 %s",
			ErrBundleCorrupt, manifest.Approval.DraftSHA256, manifest.DraftSHA256)
	}

	allFiles, err := walkRootFiles(root, "")
	if err != nil {
		return BundleManifest{}, fmt.Errorf("%w: walk bundle dir: %w", ErrBundleCorrupt, err)
	}
	actualDraftPaths := make([]string, 0, len(allFiles))
	for _, rel := range allFiles {
		if rel == manifestFileName {
			continue
		}
		actualDraftPaths = append(actualDraftPaths, rel)
	}
	if len(actualDraftPaths) != len(manifest.Files) {
		return BundleManifest{}, fmt.Errorf("%w: bundle file count mismatch (actual=%d, manifest=%d)",
			ErrBundleCorrupt, len(actualDraftPaths), len(manifest.Files))
	}

	actualSet := make(map[string]struct{}, len(actualDraftPaths))
	for _, p := range actualDraftPaths {
		actualSet[p] = struct{}{}
	}

	seenManifest := make(map[string]struct{}, len(manifest.Files))
	verifiedEntries := make([]ManifestFileEntry, 0, len(manifest.Files))
	for _, entry := range manifest.Files {
		cleanPath, err := validateDraftPath(entry.Path)
		if err != nil {
			return BundleManifest{}, fmt.Errorf("%w: invalid manifest file path %q: %w", ErrBundleCorrupt, entry.Path, err)
		}
		if _, dup := seenManifest[cleanPath]; dup {
			return BundleManifest{}, fmt.Errorf("%w: manifest lists duplicate file path %q", ErrBundleCorrupt, cleanPath)
		}
		seenManifest[cleanPath] = struct{}{}
		if _, ok := actualSet[cleanPath]; !ok {
			return BundleManifest{}, fmt.Errorf("%w: bundle is missing file %q", ErrBundleCorrupt, cleanPath)
		}
		data, err := readRegularFileInRoot(root, cleanPath)
		if err != nil {
			return BundleManifest{}, fmt.Errorf("%w: read bundle file %q: %w", ErrBundleCorrupt, cleanPath, err)
		}
		actualSHA := ComputeFileSHA256(data)
		actualSize := int64(len(data))
		if actualSHA != entry.SHA256 || actualSize != entry.SizeBytes {
			return BundleManifest{}, fmt.Errorf("%w: bundle file %q checksum mismatch (actual sha256=%s size=%d, manifest sha256=%s size=%d)",
				ErrBundleCorrupt, cleanPath, actualSHA, actualSize, entry.SHA256, entry.SizeBytes)
		}
		verifiedEntries = append(verifiedEntries, ManifestFileEntry{
			Path:        cleanPath,
			SHA256:      actualSHA,
			SizeBytes:   actualSize,
			ContentType: entry.ContentType,
		})
	}

	recomputedDraftSHA := computeDigestFromEntries(verifiedEntries)
	if recomputedDraftSHA != manifest.DraftSHA256 {
		return BundleManifest{}, fmt.Errorf("%w: recomputed draft_sha256 %s differs from manifest %s",
			ErrBundleCorrupt, recomputedDraftSHA, manifest.DraftSHA256)
	}
	return manifest, nil
}

func writeFileInRoot(root *os.Root, relPath string, data []byte) error {
	dir := path.Dir(relPath)
	if dir != "." && dir != "" {
		if err := mkdirAllInRoot(root, dir); err != nil {
			return err
		}
	}
	f, err := root.OpenFile(relPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("content: open %s: %w", relPath, err)
	}
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil {
		return fmt.Errorf("content: write %s: %w", relPath, werr)
	}
	if cerr != nil {
		return fmt.Errorf("content: close %s: %w", relPath, cerr)
	}
	return nil
}

func mkdirAllInRoot(root *os.Root, relDir string) error {
	var cur string
	for seg := range strings.SplitSeq(relDir, "/") {
		if seg == "" || seg == "." {
			continue
		}
		if cur == "" {
			cur = seg
		} else {
			cur = cur + "/" + seg
		}
		info, err := root.Lstat(cur)
		if err == nil {
			if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("content: %q is not a regular directory", cur)
			}
			continue
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("content: stat %q: %w", cur, err)
		}
		if mkErr := root.Mkdir(cur, 0o700); mkErr != nil {
			return fmt.Errorf("content: mkdir %q: %w", cur, mkErr)
		}
	}
	return nil
}

func readRegularFileInRoot(root *os.Root, relPath string) ([]byte, error) {
	info, err := root.Lstat(relPath)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("path %q is not a regular file (mode=%s)", relPath, info.Mode())
	}
	f, err := root.Open(relPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(f)
}

func walkRootFiles(root *os.Root, relDir string) ([]string, error) {
	openTarget := relDir
	if openTarget == "" {
		openTarget = "."
	}
	f, err := root.Open(openTarget)
	if err != nil {
		return nil, err
	}
	entries, err := f.ReadDir(-1)
	cerr := f.Close()
	if err != nil {
		return nil, err
	}
	if cerr != nil {
		return nil, cerr
	}

	var out []string
	for _, entry := range entries {
		name := entry.Name()
		child := name
		if relDir != "" {
			child = relDir + "/" + name
		}
		info, lerr := root.Lstat(child)
		if lerr != nil {
			return nil, lerr
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("symlink %q is forbidden", child)
		}
		if info.IsDir() {
			sub, serr := walkRootFiles(root, child)
			if serr != nil {
				return nil, serr
			}
			out = append(out, sub...)
			continue
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("non-regular file %q is forbidden", child)
		}
		out = append(out, child)
	}
	slices.Sort(out)
	return out, nil
}
