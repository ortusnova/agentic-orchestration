package apihttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

const (
	// DefaultMaxWorkspaceSnapshotBytes caps compressed .tar.gz local workspace
	// snapshot uploads (100 MiB). Larger trees should use a Tier 2 client-local
	// smolvm CoW worker rather than remote tarball upload.
	DefaultMaxWorkspaceSnapshotBytes int64 = 100 << 20

	// WorkspaceSnapshotPrefix prefixes content-addressed local workspace
	// snapshots stored in the tenant-scoped checkpoint namespace.
	WorkspaceSnapshotPrefix = "local-ws-"

	headerWorkspaceSnapshotSHA256 = "X-Content-SHA256"
)

var (
	// ErrSnapshotNotFound indicates the requested workspace snapshot does not exist
	// in the caller's tenant namespace.
	ErrSnapshotNotFound = errors.New("workspace snapshot not found")
	// ErrSnapshotTooLarge indicates the uploaded snapshot exceeded the byte ceiling.
	ErrSnapshotTooLarge = errors.New("workspace snapshot exceeds maximum allowed size")
	// ErrSnapshotIntegrityMismatch indicates the uploaded payload did not match
	// its declared X-Content-SHA256 digest.
	ErrSnapshotIntegrityMismatch = errors.New("workspace snapshot sha256 mismatch")
	// ErrSnapshotInvalidKey indicates an invalid or unsafe snapshot ref key.
	ErrSnapshotInvalidKey = errors.New("invalid workspace snapshot reference")

	snapshotRefRe    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	snapshotSHA256Re = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// WorkspaceSnapshotMeta describes a stored tenant-scoped workspace snapshot or
// interactive session checkpoint archive.
type WorkspaceSnapshotMeta struct {
	Key         string `json:"snapshot_ref"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
	ContentType string `json:"content_type,omitempty"`
}

// WorkspaceSnapshotStore abstracts tenant-scoped storage for local workspace
// seed snapshots and interactive session checkpoints without coupling api_http
// to internal/bundles.
type WorkspaceSnapshotStore interface {
	PutSnapshot(ctx context.Context, tenantID domain.TenantID, key string, r io.Reader, expectedSHA256 string, maxBytes int64) (WorkspaceSnapshotMeta, error)
	GetSnapshot(ctx context.Context, tenantID domain.TenantID, key string) (io.ReadCloser, WorkspaceSnapshotMeta, error)
	HeadSnapshot(ctx context.Context, tenantID domain.TenantID, key string) (WorkspaceSnapshotMeta, error)
}

func isSafeSnapshotRef(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" || s != raw {
		return false
	}
	if strings.Contains(s, "..") || strings.ContainsAny(s, `/\%`) {
		return false
	}
	return snapshotRefRe.MatchString(s)
}

func normalizeOptionalSHA256(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return "", nil
	}
	if !snapshotSHA256Re.MatchString(s) {
		return "", fmt.Errorf("%w: invalid X-Content-SHA256 header", ErrSnapshotIntegrityMismatch)
	}
	return s, nil
}

func contentAddressedSnapshotRef(shaHex string) string {
	if len(shaHex) < 24 {
		return WorkspaceSnapshotPrefix + shaHex
	}
	return WorkspaceSnapshotPrefix + shaHex[:24]
}

func (rt *InteractiveSessionRouter) ensureSnapshotStore(w http.ResponseWriter) bool {
	if rt.snapshots == nil {
		writeError(w, http.StatusServiceUnavailable, "workspace_snapshots_unavailable", "workspace snapshot storage is not configured")
		return false
	}
	return true
}

func (rt *InteractiveSessionRouter) maxSnapshotBytes() int64 {
	if rt.maxSnapshotBytesLimit > 0 {
		return rt.maxSnapshotBytesLimit
	}
	return DefaultMaxWorkspaceSnapshotBytes
}

func (rt *InteractiveSessionRouter) handleHeadWorkspaceSnapshot(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureSnapshotStore(w) {
		return
	}
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	ref := strings.TrimSpace(r.PathValue("ref"))
	if !isSafeSnapshotRef(ref) {
		writeError(w, http.StatusBadRequest, "invalid_snapshot_ref", "invalid workspace snapshot reference")
		return
	}
	meta, err := rt.snapshots.HeadSnapshot(r.Context(), tenantID, ref)
	if err != nil {
		writeSnapshotStoreError(w, err)
		return
	}
	setSnapshotHeaders(w, meta)
	w.WriteHeader(http.StatusOK)
}

func (rt *InteractiveSessionRouter) handleGetWorkspaceSnapshot(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureSnapshotStore(w) {
		return
	}
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	ref := strings.TrimSpace(r.PathValue("ref"))
	if !isSafeSnapshotRef(ref) {
		writeError(w, http.StatusBadRequest, "invalid_snapshot_ref", "invalid workspace snapshot reference")
		return
	}
	rc, meta, err := rt.snapshots.GetSnapshot(r.Context(), tenantID, ref)
	if err != nil {
		writeSnapshotStoreError(w, err)
		return
	}
	defer func() { _ = rc.Close() }()

	setSnapshotHeaders(w, meta)
	w.WriteHeader(http.StatusOK)
	if _, copyErr := io.Copy(w, rc); copyErr != nil {
		rt.log.Warn("workspace snapshot stream write interrupted",
			slog.String("snapshot_ref", ref),
			slog.String("error", copyErr.Error()),
		)
	}
}

func (rt *InteractiveSessionRouter) handlePostWorkspaceSnapshot(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureSnapshotStore(w) {
		return
	}
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	expectedSHA, shaErr := normalizeOptionalSHA256(r.Header.Get(headerWorkspaceSnapshotSHA256))
	if shaErr != nil {
		writeError(w, http.StatusBadRequest, "invalid_sha256", "X-Content-SHA256 must be a 64-character hex digest")
		return
	}

	maxBytes := rt.maxSnapshotBytes()

	// Fast CAS deduplication path when the caller pre-computed X-Content-SHA256.
	if expectedSHA != "" {
		ref := contentAddressedSnapshotRef(expectedSHA)
		if existing, err := rt.snapshots.HeadSnapshot(r.Context(), tenantID, ref); err == nil && existing.SHA256 == expectedSHA {
			setSnapshotDigestHeaders(w, existing)
			writeJSON(w, http.StatusOK, map[string]any{
				"snapshot_ref": existing.Key,
				"sha256":       existing.SHA256,
				"size":         existing.Size,
				"cached":       true,
			})
			return
		}
	}

	// Enforce hard request body ceiling fail-closed (returns 413 on overflow).
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)

	// Read the first 2 bytes to verify gzip magic (0x1f 0x8b) before persisting.
	var magic [2]byte
	n, magicErr := io.ReadFull(r.Body, magic[:])
	if magicErr != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](magicErr); ok {
			writeError(w, http.StatusRequestEntityTooLarge, "snapshot_too_large", fmt.Sprintf("workspace snapshot exceeds maximum size (%d MiB)", maxBytes/(1024*1024)))
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_snapshot_archive", "workspace snapshot must be a valid gzip-compressed tar archive")
		return
	}
	if n != 2 || magic[0] != 0x1f || magic[1] != 0x8b {
		writeError(w, http.StatusBadRequest, "invalid_snapshot_archive", "workspace snapshot must be a valid gzip-compressed tar archive")
		return
	}

	combined := io.MultiReader(bytes.NewReader(magic[:]), r.Body)

	var (
		ref    string
		reader io.Reader
		digest string
	)
	if expectedSHA != "" {
		ref = contentAddressedSnapshotRef(expectedSHA)
		digest = expectedSHA
		reader = combined
	} else {
		// Spool into a bounded temp file to compute the content-addressed key
		// without holding up to 100 MiB in heap memory.
		tmp, err := os.CreateTemp("", "ao-ws-snap-*")
		if err != nil {
			writeError(w, http.StatusInternalServerError, "snapshot_spool_failed", "failed to buffer workspace snapshot")
			return
		}
		tmpName := tmp.Name()
		defer func() {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}()

		hasher := sha256.New()
		if _, copyErr := io.Copy(io.MultiWriter(tmp, hasher), combined); copyErr != nil {
			if _, ok := errors.AsType[*http.MaxBytesError](copyErr); ok {
				writeError(w, http.StatusRequestEntityTooLarge, "snapshot_too_large", fmt.Sprintf("workspace snapshot exceeds maximum size (%d MiB)", maxBytes/(1024*1024)))
				return
			}
			writeError(w, http.StatusBadRequest, "snapshot_read_failed", "failed reading workspace snapshot upload")
			return
		}
		if _, seekErr := tmp.Seek(0, io.SeekStart); seekErr != nil {
			writeError(w, http.StatusInternalServerError, "snapshot_spool_failed", "failed rewinding workspace snapshot")
			return
		}
		digest = hex.EncodeToString(hasher.Sum(nil))
		ref = contentAddressedSnapshotRef(digest)
		reader = tmp
	}

	meta, err := rt.snapshots.PutSnapshot(r.Context(), tenantID, ref, reader, digest, maxBytes)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok || errors.Is(err, ErrSnapshotTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "snapshot_too_large", fmt.Sprintf("workspace snapshot exceeds maximum size (%d MiB)", maxBytes/(1024*1024)))
			return
		}
		writeSnapshotStoreError(w, err)
		return
	}

	setSnapshotDigestHeaders(w, meta)
	writeJSON(w, http.StatusCreated, map[string]any{
		"snapshot_ref": meta.Key,
		"sha256":       meta.SHA256,
		"size":         meta.Size,
		"cached":       false,
	})
}

func setSnapshotDigestHeaders(w http.ResponseWriter, meta WorkspaceSnapshotMeta) {
	w.Header().Set("Cache-Control", "no-store")
	if meta.SHA256 != "" {
		w.Header().Set(headerWorkspaceSnapshotSHA256, meta.SHA256)
		w.Header().Set("ETag", `"`+meta.SHA256+`"`)
	}
}

func setSnapshotHeaders(w http.ResponseWriter, meta WorkspaceSnapshotMeta) {
	ct := strings.TrimSpace(meta.ContentType)
	if ct == "" {
		ct = "application/gzip"
	}
	w.Header().Set("Content-Type", ct)
	if meta.Size >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
	}
	setSnapshotDigestHeaders(w, meta)
}

func writeSnapshotStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrSnapshotNotFound):
		writeError(w, http.StatusNotFound, "snapshot_not_found", "workspace snapshot not found")
	case errors.Is(err, ErrSnapshotInvalidKey):
		writeError(w, http.StatusBadRequest, "invalid_snapshot_ref", "invalid workspace snapshot reference")
	case errors.Is(err, ErrSnapshotIntegrityMismatch):
		writeError(w, http.StatusBadRequest, "integrity_mismatch", "workspace snapshot SHA-256 mismatch")
	case errors.Is(err, ErrSnapshotTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "snapshot_too_large", "workspace snapshot exceeds maximum allowed size")
	default:
		writeError(w, http.StatusInternalServerError, "snapshot_store_error", "workspace snapshot storage error")
	}
}
