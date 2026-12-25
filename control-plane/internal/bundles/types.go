// Package bundles implements authenticated shared storage for Git seed bundles
// and cross-worker interactive workspace checkpoints (local filesystem and
// S3/MinIO backends plus HTTP handlers ready to mount at /api/v1/bundles/ and
// /api/v1/checkpoints/ in ao-control --role=control).
package bundles

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"regexp"
	"strings"
	"time"
)

// Namespace isolates Git seed bundles from interactive workspace checkpoints.
type Namespace string

const (
	// NamespaceBundles stores Git seed and snapshot bundles (/api/v1/bundles/).
	NamespaceBundles Namespace = "bundles"
	// NamespaceCheckpoints stores cross-worker interactive workspace checkpoints
	// (/api/v1/checkpoints/).
	NamespaceCheckpoints Namespace = "checkpoints"
	// NamespaceTranscripts stores tenant-scoped acp-broker session transcripts
	// (/v1/workstreams/{ws}/sessions/{sess}).
	NamespaceTranscripts Namespace = "transcripts"
	// NamespaceSnapshots stores tenant-scoped acp-broker workspace resume
	// snapshots (/v1/snapshots).
	NamespaceSnapshots Namespace = "snapshots"

	// DefaultTenantID is the single-tenant compatibility tenant identifier.
	DefaultTenantID = "default"

	// BundlesPrefix is the HTTP route prefix for Git seed/snapshot bundles.
	BundlesPrefix = "/api/v1/bundles/"
	// CheckpointsPrefix is the HTTP route prefix for interactive checkpoints.
	CheckpointsPrefix = "/api/v1/checkpoints/"

	// HeaderContentSHA256 carries the hex-encoded SHA-256 digest of a bundle or
	// checkpoint payload for end-to-end integrity verification.
	HeaderContentSHA256 = "X-Content-SHA256"

	// DefaultMaxObjectBytes caps a single bundle or checkpoint upload (256 MiB).
	DefaultMaxObjectBytes int64 = 256 << 20
	// DefaultContentType is used when PutOptions.ContentType is empty.
	DefaultContentType = "application/octet-stream"

	maxKeyLength   = 256
	maxKeySegments = 6
)

// GrantInfo describes a verified dynamic bearer token grant returned by
// HandlerConfig.IntrospectGrant.
type GrantInfo struct {
	Active    bool
	TenantID  string
	Job       string
	SessionID string
}

type tenantContextKey struct{}

// ContextWithTenant returns a derived context carrying a verified tenant ID.
func ContextWithTenant(ctx context.Context, tenantID string) context.Context {
	return context.WithValue(ctx, tenantContextKey{}, strings.TrimSpace(tenantID))
}

// TenantFromContext extracts a tenant ID attached via ContextWithTenant.
func TenantFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	v, ok := ctx.Value(tenantContextKey{}).(string)
	if !ok {
		return "", false
	}
	return v, true
}

// SanitizeTenantID validates a tenant identifier as a single safe path segment,
// rejecting empty values, traversal, slashes, percent encodings, and control chars.
func SanitizeTenantID(raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return "", fmt.Errorf("%w: tenant_id must be non-empty without surrounding whitespace", ErrInvalidKey)
	}
	if strings.ContainsAny(raw, `/\%`) || strings.Contains(raw, "..") {
		return "", fmt.Errorf("%w: forbidden characters in tenant_id %q", ErrInvalidKey, raw)
	}
	for _, r := range raw {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("%w: control character in tenant_id", ErrInvalidKey)
		}
	}
	if !keySegmentRe.MatchString(raw) {
		return "", fmt.Errorf("%w: invalid tenant_id %q", ErrInvalidKey, raw)
	}
	return raw, nil
}

var (
	// ErrNotFound indicates the requested bundle or checkpoint does not exist.
	ErrNotFound = errors.New("bundles: object not found")
	// ErrInvalidKey indicates an invalid namespace, key, or path traversal attempt.
	ErrInvalidKey = errors.New("bundles: invalid object key")
	// ErrTooLarge indicates an upload exceeded the configured byte ceiling.
	ErrTooLarge = errors.New("bundles: payload exceeds maximum size")
	// ErrIntegrityMismatch indicates the payload SHA-256 did not match expected metadata.
	ErrIntegrityMismatch = errors.New("bundles: sha256 integrity mismatch")
)

var (
	keySegmentRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	sha256HexRe  = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// ObjectMeta describes a stored bundle or checkpoint object.
type ObjectMeta struct {
	Namespace   Namespace `json:"namespace"`
	Key         string    `json:"key"`
	Size        int64     `json:"size"`
	SHA256      string    `json:"sha256"`
	ContentType string    `json:"content_type,omitempty"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// PutOptions configures a Store.Put upload.
type PutOptions struct {
	ContentType    string
	ExpectedSHA256 string
	MaxBytes       int64
}

// Store abstracts durable shared storage for Git seed bundles and cross-worker
// interactive workspace checkpoints.
type Store interface {
	Put(ctx context.Context, ns Namespace, key string, r io.Reader, opts PutOptions) (ObjectMeta, error)
	Get(ctx context.Context, ns Namespace, key string) (io.ReadCloser, ObjectMeta, error)
	Head(ctx context.Context, ns Namespace, key string) (ObjectMeta, error)
	Delete(ctx context.Context, ns Namespace, key string) error
}

// ValidateNamespace checks that ns is a supported storage namespace.
func ValidateNamespace(ns Namespace) error {
	switch ns {
	case NamespaceBundles, NamespaceCheckpoints, NamespaceTranscripts, NamespaceSnapshots:
		return nil
	default:
		return fmt.Errorf("%w: unsupported namespace %q", ErrInvalidKey, ns)
	}
}

// SanitizeKey validates and normalizes an object key, rejecting empty keys,
// leading/trailing/double slashes, backslashes, traversal segments, percent
// encodings, and control characters fail-closed.
func SanitizeKey(raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return "", fmt.Errorf("%w: key must be non-empty without surrounding whitespace", ErrInvalidKey)
	}
	if len(raw) > maxKeyLength {
		return "", fmt.Errorf("%w: key length %d exceeds %d", ErrInvalidKey, len(raw), maxKeyLength)
	}
	if strings.HasPrefix(raw, "/") || strings.HasSuffix(raw, "/") || strings.Contains(raw, "//") ||
		strings.Contains(raw, `\`) || strings.Contains(raw, "..") || strings.Contains(raw, "%") {
		return "", fmt.Errorf("%w: forbidden path characters in %q", ErrInvalidKey, raw)
	}
	for _, r := range raw {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("%w: control character in key", ErrInvalidKey)
		}
	}
	parts := strings.Split(raw, "/")
	if len(parts) == 0 || len(parts) > maxKeySegments {
		return "", fmt.Errorf("%w: key must contain 1..%d segments", ErrInvalidKey, maxKeySegments)
	}
	for _, seg := range parts {
		if seg == "." || seg == ".." || !keySegmentRe.MatchString(seg) {
			return "", fmt.Errorf("%w: invalid segment %q", ErrInvalidKey, seg)
		}
	}
	return strings.Join(parts, "/"), nil
}

// NormalizeSHA256 validates an optional lowercase/uppercase hex SHA-256 digest.
func NormalizeSHA256(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return "", nil
	}
	if !sha256HexRe.MatchString(s) {
		return "", fmt.Errorf("%w: invalid sha256 digest %q", ErrIntegrityMismatch, raw)
	}
	return s, nil
}

func effectiveMaxBytes(storeMax, reqMax int64) int64 {
	limit := storeMax
	if limit <= 0 {
		limit = DefaultMaxObjectBytes
	}
	if reqMax > 0 && reqMax < limit {
		limit = reqMax
	}
	return limit
}

// verifyingReadCloser checks the SHA-256 digest of a streamed payload on EOF so
// storage or transit corruption fails closed with ErrIntegrityMismatch.
type verifyingReadCloser struct {
	rc       io.ReadCloser
	hasher   hash.Hash
	expected string
	verified bool
}

func newVerifyingReadCloser(rc io.ReadCloser, expectedSHA256 string) io.ReadCloser {
	if expectedSHA256 == "" {
		return rc
	}
	return &verifyingReadCloser{
		rc:       rc,
		hasher:   sha256.New(),
		expected: strings.ToLower(expectedSHA256),
	}
}

func (v *verifyingReadCloser) Read(p []byte) (int, error) {
	n, err := v.rc.Read(p)
	if n > 0 {
		_, _ = v.hasher.Write(p[:n])
	}
	if errors.Is(err, io.EOF) && !v.verified {
		v.verified = true
		got := hex.EncodeToString(v.hasher.Sum(nil))
		if got != v.expected {
			return n, fmt.Errorf("%w: got %s, want %s", ErrIntegrityMismatch, got, v.expected)
		}
	}
	return n, err
}

func (v *verifyingReadCloser) Close() error {
	return v.rc.Close()
}
