package cp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// BundleNamespace isolates Git seed/snapshot bundles from interactive workspace
// checkpoints, matching control-plane/internal/bundles.
type BundleNamespace string

const (
	// BundleNamespaceBundles targets /api/v1/bundles/.
	BundleNamespaceBundles BundleNamespace = "bundles"
	// BundleNamespaceCheckpoints targets /api/v1/checkpoints/.
	BundleNamespaceCheckpoints BundleNamespace = "checkpoints"

	// BundlesPrefix is the ao-control HTTP prefix for Git seed and snapshot bundles.
	BundlesPrefix = "/api/v1/bundles/"
	// CheckpointsPrefix is the ao-control HTTP prefix for cross-worker checkpoints.
	CheckpointsPrefix = "/api/v1/checkpoints/"

	// HeaderContentSHA256 carries the hex-encoded SHA-256 digest of a bundle or
	// checkpoint payload for end-to-end integrity verification.
	HeaderContentSHA256 = "X-Content-SHA256"

	defaultBundleTimeout     = 2 * time.Minute
	defaultBundleContentType = "application/octet-stream"
	maxBundleKeyLength       = 256
	maxBundleKeySegments     = 6
)

var (
	// ErrBundleNotFound indicates a 404 response from the shared bundle store.
	ErrBundleNotFound = errors.New("cp: bundle object not found")
	// ErrBundleInvalidKey indicates an invalid namespace, key, or path traversal.
	ErrBundleInvalidKey = errors.New("cp: invalid bundle key")
	// ErrBundleIntegrity indicates a SHA-256 integrity mismatch in transit or on the server.
	ErrBundleIntegrity = errors.New("cp: bundle sha256 integrity mismatch")
	// ErrBundleAuthRequired indicates no bearer token was configured for bundle requests.
	ErrBundleAuthRequired = errors.New("cp: bundle bearer token is required")
	// ErrBundleMethodNotAllowed indicates the bundle server returned HTTP 405
	// (e.g., HEAD not supported by an older or minimal bundle endpoint).
	ErrBundleMethodNotAllowed = errors.New("cp: bundle method not allowed")

	bundleKeySegRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	sha256HexRe    = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// BundleObjectMeta matches control-plane/internal/bundles.ObjectMeta.
type BundleObjectMeta struct {
	Namespace   BundleNamespace `json:"namespace"`
	Key         string          `json:"key"`
	Size        int64           `json:"size"`
	SHA256      string          `json:"sha256"`
	ContentType string          `json:"content_type,omitempty"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

// BundleClient talks to ao-control's /api/v1/bundles/ and /api/v1/checkpoints/
// endpoints using Bearer auth and end-to-end X-Content-SHA256 verification.
type BundleClient struct {
	// BaseURL is ao-control's HTTP(S) base URL (without trailing slash).
	BaseURL string
	// HTTP is the HTTP client (may carry Pomerium mTLS).
	HTTP *http.Client
	// TokenFile optionally names a file containing the bearer token.
	TokenFile string
	// BearerToken optionally supplies a static bearer token (for tests).
	BearerToken secret.Secret
	// TokenFunc optionally resolves a fresh bearer token per request.
	TokenFunc func(ctx context.Context) (string, error)
	// IdentityHeader and WorkerID optionally attach worker identity headers.
	IdentityHeader string
	WorkerID       string
	// TenantID optionally scopes bundle and checkpoint requests via X-Tenant-ID.
	// A tenant ID attached via WithTenantID(ctx, ...) takes precedence per call.
	TenantID string
	// Timeout bounds each HTTP request. Default: 2 minutes.
	Timeout time.Duration
}

// SanitizeBundleKey validates a bundle or checkpoint object key fail-closed,
// matching control-plane/internal/bundles.SanitizeKey.
func SanitizeBundleKey(raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return "", fmt.Errorf("%w: key must be non-empty without surrounding whitespace", ErrBundleInvalidKey)
	}
	if len(raw) > maxBundleKeyLength {
		return "", fmt.Errorf("%w: key length %d exceeds %d", ErrBundleInvalidKey, len(raw), maxBundleKeyLength)
	}
	if strings.HasPrefix(raw, "/") || strings.HasSuffix(raw, "/") || strings.Contains(raw, "//") ||
		strings.Contains(raw, `\`) || strings.Contains(raw, "..") || strings.Contains(raw, "%") {
		return "", fmt.Errorf("%w: forbidden path characters in %q", ErrBundleInvalidKey, raw)
	}
	for _, r := range raw {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("%w: control character in key", ErrBundleInvalidKey)
		}
	}
	parts := strings.Split(raw, "/")
	if len(parts) == 0 || len(parts) > maxBundleKeySegments {
		return "", fmt.Errorf("%w: key must contain 1..%d segments", ErrBundleInvalidKey, maxBundleKeySegments)
	}
	for _, seg := range parts {
		if seg == "." || seg == ".." || !bundleKeySegRe.MatchString(seg) {
			return "", fmt.Errorf("%w: invalid segment %q", ErrBundleInvalidKey, seg)
		}
	}
	return strings.Join(parts, "/"), nil
}

// Put uploads data to /api/v1/{ns}/{key} with X-Content-SHA256 integrity header.
func (c *BundleClient) Put(ctx context.Context, ns BundleNamespace, key string, data []byte, contentType string) (BundleObjectMeta, error) {
	endpoint, cleanKey, err := c.endpoint(ns, key)
	if err != nil {
		return BundleObjectMeta{}, err
	}
	tok, err := c.token(ctx)
	if err != nil {
		return BundleObjectMeta{}, err
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])

	ctx, cancel := context.WithTimeout(ctx, c.timeout())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, bytes.NewReader(data))
	if err != nil {
		return BundleObjectMeta{}, err
	}
	c.setAuthHeaders(ctx, req, tok)
	ct := strings.TrimSpace(contentType)
	if ct == "" {
		ct = defaultBundleContentType
	}
	req.Header.Set("Content-Type", ct)
	req.Header.Set(HeaderContentSHA256, digest)
	req.ContentLength = int64(len(data))

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return BundleObjectMeta{}, fmt.Errorf("cp: bundle put %s/%s: %w", ns, cleanKey, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return BundleObjectMeta{}, fmt.Errorf("cp: bundle put %s/%s: read response: %w", ns, cleanKey, err)
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return BundleObjectMeta{}, c.statusErr("put", ns, cleanKey, resp.StatusCode, raw)
	}
	var meta BundleObjectMeta
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &meta); err != nil {
			return BundleObjectMeta{}, fmt.Errorf("cp: bundle put %s/%s: decode metadata: %w", ns, cleanKey, err)
		}
	}
	if meta.Namespace == "" {
		meta.Namespace = ns
	}
	if meta.Key == "" {
		meta.Key = cleanKey
	}
	if meta.SHA256 == "" {
		meta.SHA256 = strings.ToLower(strings.TrimSpace(resp.Header.Get(HeaderContentSHA256)))
	}
	if meta.SHA256 != "" && meta.SHA256 != digest {
		return BundleObjectMeta{}, fmt.Errorf("%w: server returned sha256 %s, uploaded %s", ErrBundleIntegrity, meta.SHA256, digest)
	}
	return meta, nil
}

// Get downloads /api/v1/{ns}/{key} into a stream that verifies X-Content-SHA256
// fail-closed on EOF when the server supplies a digest header.
func (c *BundleClient) Get(ctx context.Context, ns BundleNamespace, key string) (io.ReadCloser, BundleObjectMeta, error) {
	return c.GetWithQuery(ctx, ns, key, nil)
}

// GetWithQuery downloads /api/v1/{ns}/{key} with optional query parameters
// (such as repo and base_branch hints for on-demand seed bundle materialization)
// into a stream that verifies X-Content-SHA256 fail-closed on EOF.
func (c *BundleClient) GetWithQuery(ctx context.Context, ns BundleNamespace, key string, query url.Values) (io.ReadCloser, BundleObjectMeta, error) {
	endpoint, cleanKey, err := c.endpoint(ns, key)
	if err != nil {
		return nil, BundleObjectMeta{}, err
	}
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	tok, err := c.token(ctx)
	if err != nil {
		return nil, BundleObjectMeta{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, BundleObjectMeta{}, err
	}
	c.setAuthHeaders(ctx, req, tok)
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, BundleObjectMeta{}, fmt.Errorf("cp: bundle get %s/%s: %w", ns, cleanKey, err)
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		return nil, BundleObjectMeta{}, c.statusErr("get", ns, cleanKey, resp.StatusCode, raw)
	}
	meta, err := metaFromHeaders(ns, cleanKey, resp.Header, resp.ContentLength)
	if err != nil {
		_ = resp.Body.Close()
		return nil, BundleObjectMeta{}, err
	}
	rc := newSHA256VerifyingReader(resp.Body, meta.SHA256)
	return rc, meta, nil
}

// GetBytes downloads /api/v1/{ns}/{key} into memory while enforcing SHA-256
// verification and maxBytes (default 256 MiB when <= 0).
func (c *BundleClient) GetBytes(ctx context.Context, ns BundleNamespace, key string, maxBytes int64) ([]byte, BundleObjectMeta, error) {
	if maxBytes <= 0 {
		maxBytes = 256 << 20
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout())
	defer cancel()
	rc, meta, err := c.Get(ctx, ns, key)
	if err != nil {
		return nil, BundleObjectMeta{}, err
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return nil, BundleObjectMeta{}, err
	}
	if int64(len(data)) > maxBytes {
		return nil, BundleObjectMeta{}, fmt.Errorf("cp: bundle %s/%s exceeds %d byte limit", ns, key, maxBytes)
	}
	return data, meta, nil
}

// Head queries metadata for /api/v1/{ns}/{key} without downloading the payload.
func (c *BundleClient) Head(ctx context.Context, ns BundleNamespace, key string) (BundleObjectMeta, error) {
	endpoint, cleanKey, err := c.endpoint(ns, key)
	if err != nil {
		return BundleObjectMeta{}, err
	}
	tok, err := c.token(ctx)
	if err != nil {
		return BundleObjectMeta{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, endpoint, nil)
	if err != nil {
		return BundleObjectMeta{}, err
	}
	c.setAuthHeaders(ctx, req, tok)
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return BundleObjectMeta{}, fmt.Errorf("cp: bundle head %s/%s: %w", ns, cleanKey, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return BundleObjectMeta{}, c.statusErr("head", ns, cleanKey, resp.StatusCode, raw)
	}
	return metaFromHeaders(ns, cleanKey, resp.Header, resp.ContentLength)
}

// Delete removes /api/v1/{ns}/{key} from the shared bundle store.
func (c *BundleClient) Delete(ctx context.Context, ns BundleNamespace, key string) error {
	endpoint, cleanKey, err := c.endpoint(ns, key)
	if err != nil {
		return err
	}
	tok, err := c.token(ctx)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return err
	}
	c.setAuthHeaders(ctx, req, tok)
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("cp: bundle delete %s/%s: %w", ns, cleanKey, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return c.statusErr("delete", ns, cleanKey, resp.StatusCode, raw)
	}
	return nil
}

func (c *BundleClient) endpoint(ns BundleNamespace, key string) (string, string, error) {
	if c == nil || strings.TrimSpace(c.BaseURL) == "" {
		return "", "", errors.New("cp: bundle client base URL is required")
	}
	var prefix string
	switch ns {
	case BundleNamespaceBundles:
		prefix = BundlesPrefix
	case BundleNamespaceCheckpoints:
		prefix = CheckpointsPrefix
	default:
		return "", "", fmt.Errorf("%w: unsupported namespace %q", ErrBundleInvalidKey, ns)
	}
	cleanKey, err := SanitizeBundleKey(key)
	if err != nil {
		return "", "", err
	}
	return strings.TrimRight(c.BaseURL, "/") + prefix + cleanKey, cleanKey, nil
}

func (c *BundleClient) token(ctx context.Context) (string, error) {
	if c.TokenFunc != nil {
		tok, err := c.TokenFunc(ctx)
		if err != nil {
			return "", fmt.Errorf("cp: resolve bundle token: %w", err)
		}
		tok = strings.TrimSpace(tok)
		if tok == "" {
			return "", ErrBundleAuthRequired
		}
		return tok, nil
	}
	if strings.TrimSpace(c.TokenFile) != "" {
		b, err := os.ReadFile(c.TokenFile) // #nosec G304 -- operator-configured token file path
		if err != nil {
			return "", fmt.Errorf("cp: read bundle token file: %w", err)
		}
		tok := strings.TrimSpace(string(b))
		clear(b)
		if tok == "" {
			return "", ErrBundleAuthRequired
		}
		return tok, nil
	}
	if tok := strings.TrimSpace(c.BearerToken.Expose()); tok != "" {
		return tok, nil
	}
	return "", ErrBundleAuthRequired
}

func (c *BundleClient) setAuthHeaders(ctx context.Context, req *http.Request, tok string) {
	req.Header.Set("Authorization", "Bearer "+tok)
	if c.IdentityHeader != "" && c.WorkerID != "" {
		req.Header.Set(c.IdentityHeader, c.WorkerID)
	}
	if tid := TenantIDFromContext(ctx); tid != "" {
		req.Header.Set(HeaderTenantID, tid)
	} else if tid := strings.TrimSpace(c.TenantID); tid != "" {
		req.Header.Set(HeaderTenantID, tid)
	}
}

func (c *BundleClient) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: c.timeout()}
}

func (c *BundleClient) timeout() time.Duration {
	if c.Timeout > 0 {
		return c.Timeout
	}
	return defaultBundleTimeout
}

func (c *BundleClient) statusErr(op string, ns BundleNamespace, key string, status int, body []byte) error {
	msg := strings.TrimSpace(string(body))
	switch status {
	case http.StatusNotFound:
		return fmt.Errorf("%w: %s %s/%s", ErrBundleNotFound, op, ns, key)
	case http.StatusUnprocessableEntity:
		return fmt.Errorf("%w: %s %s/%s: %s", ErrBundleIntegrity, op, ns, key, msg)
	case http.StatusBadRequest:
		return fmt.Errorf("%w: %s %s/%s: %s", ErrBundleInvalidKey, op, ns, key, msg)
	case http.StatusMethodNotAllowed:
		return fmt.Errorf("%w: %s %s/%s: %s", ErrBundleMethodNotAllowed, op, ns, key, msg)
	default:
		return fmt.Errorf("cp: bundle %s %s/%s: HTTP %d: %s", op, ns, key, status, msg)
	}
}

func metaFromHeaders(ns BundleNamespace, key string, h http.Header, contentLength int64) (BundleObjectMeta, error) {
	digest := strings.ToLower(strings.TrimSpace(h.Get(HeaderContentSHA256)))
	if digest != "" && !sha256HexRe.MatchString(digest) {
		return BundleObjectMeta{}, fmt.Errorf("%w: malformed server %s header %q", ErrBundleIntegrity, HeaderContentSHA256, digest)
	}
	size := contentLength
	if size < 0 {
		if raw := strings.TrimSpace(h.Get("Content-Length")); raw != "" {
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
				size = n
			}
		}
	}
	return BundleObjectMeta{
		Namespace:   ns,
		Key:         key,
		Size:        size,
		SHA256:      digest,
		ContentType: h.Get("Content-Type"),
	}, nil
}

type sha256VerifyingReader struct {
	rc       io.ReadCloser
	hasher   hash.Hash
	expected string
	verified bool
}

func newSHA256VerifyingReader(rc io.ReadCloser, expected string) io.ReadCloser {
	if expected == "" {
		return rc
	}
	return &sha256VerifyingReader{
		rc:       rc,
		hasher:   sha256.New(),
		expected: strings.ToLower(expected),
	}
}

func (v *sha256VerifyingReader) Read(p []byte) (int, error) {
	n, err := v.rc.Read(p)
	if n > 0 {
		_, _ = v.hasher.Write(p[:n])
	}
	if errors.Is(err, io.EOF) && !v.verified {
		v.verified = true
		got := hex.EncodeToString(v.hasher.Sum(nil))
		if got != v.expected {
			return n, fmt.Errorf("%w: got %s, want %s", ErrBundleIntegrity, got, v.expected)
		}
	}
	return n, err
}

func (v *sha256VerifyingReader) Close() error {
	return v.rc.Close()
}
