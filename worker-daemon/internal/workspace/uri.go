package workspace

import (
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
)

const filesScheme = "files"

var spaceNameRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// FilesSpec is the parsed, canonical target of a files://<space>[/<subpath>] URI.
type FilesSpec struct {
	// Space is the OpenCloud/WebDAV space identifier (e.g. "brian" or "team-eng").
	Space string
	// Subpath is the canonical POSIX relative subpath inside the space without
	// leading or trailing slashes (e.g. "ortus-nova" or "ortus-nova/docs").
	// Empty means the space root.
	Subpath string
}

// CanonicalURI returns the normalized files:// URI.
func (s FilesSpec) CanonicalURI() string {
	if s.Subpath == "" {
		return filesScheme + "://" + s.Space
	}
	return filesScheme + "://" + s.Space + "/" + s.Subpath
}

// ParseFilesURI parses and strictly validates a files://<space>[/<subpath>] URI.
// It fails closed on embedded credentials, query strings, fragments, backslashes,
// control characters, percent-encoded traversal sequences, and "." or ".." segments.
func ParseFilesURI(raw string) (FilesSpec, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return FilesSpec{}, fmt.Errorf("%w: empty URI", ErrInvalidURI)
	}
	if hasControlOrBackslash(trimmed) {
		return FilesSpec{}, fmt.Errorf("%w: control character or backslash in URI", ErrPathTraversal)
	}
	if hasEncodedTraversal(trimmed) {
		return FilesSpec{}, fmt.Errorf("%w: percent-encoded traversal in URI", ErrPathTraversal)
	}

	u, err := url.Parse(trimmed)
	if err != nil {
		return FilesSpec{}, fmt.Errorf("%w: %w", ErrInvalidURI, err)
	}
	if !strings.EqualFold(u.Scheme, filesScheme) {
		return FilesSpec{}, fmt.Errorf("%w: expected scheme %q, got %q", ErrInvalidURI, filesScheme, u.Scheme)
	}
	if u.User != nil {
		return FilesSpec{}, fmt.Errorf("%w: embedded credentials are forbidden in files:// URI", ErrInvalidURI)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return FilesSpec{}, fmt.Errorf("%w: query strings and fragments are forbidden in files:// URI", ErrInvalidURI)
	}
	if strings.Contains(u.Host, ":") {
		return FilesSpec{}, fmt.Errorf("%w: port is forbidden in files:// space identifier", ErrInvalidURI)
	}

	space := u.Host
	if space == "" || space == "." || space == ".." || strings.Contains(space, "..") || !spaceNameRe.MatchString(space) {
		return FilesSpec{}, fmt.Errorf("%w: invalid space identifier %q", ErrInvalidURI, space)
	}

	// Inspect the raw escaped path (if present) as well as the decoded path so
	// double slashes or raw ".." segments are caught before any normalization.
	rawPath := u.EscapedPath()
	if rawPath == "" || rawPath == "/" {
		return FilesSpec{Space: space}, nil
	}
	if !strings.HasPrefix(rawPath, "/") {
		return FilesSpec{}, fmt.Errorf("%w: malformed path %q", ErrInvalidURI, rawPath)
	}

	// Allow a single trailing slash (e.g. files://brian/ortus-nova/) but reject
	// duplicate slashes or traversal segments.
	trimmedPath := strings.TrimSuffix(rawPath[1:], "/")
	if trimmedPath == "" {
		return FilesSpec{Space: space}, nil
	}
	if strings.HasSuffix(trimmedPath, "/") || strings.Contains(trimmedPath, "//") {
		return FilesSpec{}, fmt.Errorf("%w: empty path segment in %q", ErrPathTraversal, rawPath)
	}

	parts := strings.Split(trimmedPath, "/")
	cleanParts := make([]string, 0, len(parts))
	for _, seg := range parts {
		if hasEncodedTraversal(seg) {
			return FilesSpec{}, fmt.Errorf("%w: encoded traversal segment %q", ErrPathTraversal, seg)
		}
		decoded, unescErr := url.PathUnescape(seg)
		if unescErr != nil {
			return FilesSpec{}, fmt.Errorf("%w: invalid path escape %q", ErrInvalidURI, seg)
		}
		if err := validatePathSegment(decoded); err != nil {
			return FilesSpec{}, err
		}
		cleanParts = append(cleanParts, decoded)
	}

	canonical := strings.Join(cleanParts, "/")
	if path.Clean("/"+canonical) != "/"+canonical {
		return FilesSpec{}, fmt.Errorf("%w: non-canonical subpath %q", ErrPathTraversal, canonical)
	}
	return FilesSpec{Space: space, Subpath: canonical}, nil
}

// ValidateRelPath validates a canonical POSIX relative path within a workspace.
func ValidateRelPath(rel string) (string, error) {
	if rel == "" {
		return "", fmt.Errorf("%w: empty relative path", ErrPathTraversal)
	}
	if hasControlOrBackslash(rel) {
		return "", fmt.Errorf("%w: illegal character in %q", ErrPathTraversal, rel)
	}
	if strings.HasPrefix(rel, "/") || strings.HasSuffix(rel, "/") || strings.Contains(rel, "//") {
		return "", fmt.Errorf("%w: non-canonical relative path %q", ErrPathTraversal, rel)
	}
	for seg := range strings.SplitSeq(rel, "/") {
		if err := validatePathSegment(seg); err != nil {
			return "", err
		}
	}
	if path.Clean("/"+rel) != "/"+rel {
		return "", fmt.Errorf("%w: non-canonical relative path %q", ErrPathTraversal, rel)
	}
	return rel, nil
}

// ConfineLocalPath resolves relPath strictly inside rootDir, rejecting path
// traversal, absolute escapes, and symlinks anywhere along the target path.
func ConfineLocalPath(rootDir, relPath string) (string, error) {
	cleanRel, err := ValidateRelPath(relPath)
	if err != nil {
		return "", err
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return "", fmt.Errorf("resolve workspace root: %w", err)
	}
	evalRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return "", fmt.Errorf("eval workspace root symlinks: %w", err)
	}

	target := filepath.Join(evalRoot, filepath.FromSlash(cleanRel))
	relCheck, err := filepath.Rel(evalRoot, target)
	if err != nil || relCheck == "." || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(os.PathSeparator)) || filepath.IsAbs(relCheck) {
		return "", fmt.Errorf("%w: %q escapes %q", ErrPathTraversal, relPath, rootDir)
	}

	// Walk every existing path component beneath evalRoot and refuse symlinks.
	cur := evalRoot
	for seg := range strings.SplitSeq(cleanRel, "/") {
		cur = filepath.Join(cur, seg)
		info, lstatErr := os.Lstat(cur)
		if lstatErr != nil {
			if os.IsNotExist(lstatErr) {
				break
			}
			return "", fmt.Errorf("stat workspace path %q: %w", cleanRel, lstatErr)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: %q", ErrSymlinkRefused, cleanRel)
		}
	}

	return target, nil
}

// ConfineRemoteHref validates a WebDAV PROPFIND <D:href> against the bound
// canonical remote scope prefix (e.g. "/dav/spaces/brian/ortus-nova/") and
// returns the canonical POSIX relative path within that scope.
//
// If href equals the scope root itself, isSelf is true and relPath is "".
// Any href outside scopeBasePath or containing traversal fails closed.
func ConfineRemoteHref(scopeBasePath, rawHref string) (relPath string, isSelf bool, err error) {
	href := strings.TrimSpace(rawHref)
	if href == "" {
		return "", false, fmt.Errorf("%w: empty WebDAV href", ErrPathTraversal)
	}
	if hasControlOrBackslash(href) || hasEncodedTraversal(href) {
		return "", false, fmt.Errorf("%w: unsafe WebDAV href %q", ErrPathTraversal, rawHref)
	}

	parsedHref, parseErr := url.Parse(href)
	if parseErr != nil {
		return "", false, fmt.Errorf("%w: invalid WebDAV href %q", ErrPathTraversal, rawHref)
	}

	// Validate every raw segment of the href path before decoding so ".." cannot
	// be disguised by path.Clean.
	escapedPath := parsedHref.EscapedPath()
	if escapedPath == "" {
		return "", false, fmt.Errorf("%w: empty path in WebDAV href %q", ErrPathTraversal, rawHref)
	}

	normScope := "/" + strings.Trim(scopeBasePath, "/")
	if normScope == "/" {
		normScope = ""
	}

	trimmedHref := strings.TrimRight(escapedPath, "/")
	if trimmedHref == "" {
		trimmedHref = "/"
	}
	rawParts := strings.Split(strings.TrimPrefix(trimmedHref, "/"), "/")
	decodedParts := make([]string, 0, len(rawParts))
	for _, seg := range rawParts {
		if seg == "" {
			if trimmedHref == "/" {
				continue
			}
			return "", false, fmt.Errorf("%w: empty segment in WebDAV href %q", ErrPathTraversal, rawHref)
		}
		if hasEncodedTraversal(seg) {
			return "", false, fmt.Errorf("%w: encoded traversal in WebDAV href %q", ErrPathTraversal, rawHref)
		}
		dec, decErr := url.PathUnescape(seg)
		if decErr != nil {
			return "", false, fmt.Errorf("%w: bad escape in WebDAV href %q", ErrPathTraversal, rawHref)
		}
		if err := validatePathSegment(dec); err != nil {
			return "", false, err
		}
		decodedParts = append(decodedParts, dec)
	}

	decodedHref := "/" + strings.Join(decodedParts, "/")
	if normScope == "" {
		if decodedHref == "/" {
			return "", true, nil
		}
		rel := strings.TrimPrefix(decodedHref, "/")
		validRel, vErr := ValidateRelPath(rel)
		if vErr != nil {
			return "", false, vErr
		}
		return validRel, false, nil
	}

	if decodedHref == normScope {
		return "", true, nil
	}
	prefix := normScope + "/"
	if !strings.HasPrefix(decodedHref, prefix) {
		return "", false, fmt.Errorf("%w: WebDAV href %q escapes scope %q", ErrPathTraversal, rawHref, normScope)
	}
	rel := strings.TrimPrefix(decodedHref, prefix)
	validRel, vErr := ValidateRelPath(rel)
	if vErr != nil {
		return "", false, vErr
	}
	return validRel, false, nil
}

func validatePathSegment(seg string) error {
	if seg == "" || seg == "." || seg == ".." {
		return fmt.Errorf("%w: forbidden path segment %q", ErrPathTraversal, seg)
	}
	if strings.ContainsAny(seg, `/\`) || hasControlOrBackslash(seg) {
		return fmt.Errorf("%w: forbidden separator or control character in segment %q", ErrPathTraversal, seg)
	}
	return nil
}

func hasControlOrBackslash(s string) bool {
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b < 0x20 || b == 0x7f || b == '\\' {
			return true
		}
	}
	return false
}

func hasEncodedTraversal(s string) bool {
	lower := strings.ToLower(s)
	return strings.Contains(lower, "%2e") ||
		strings.Contains(lower, "%2f") ||
		strings.Contains(lower, "%5c") ||
		strings.Contains(lower, "%00") ||
		strings.Contains(lower, "%25")
}
