package machine

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
)

const (
	defaultLocalFSCacheName = "local-fs"
	defaultHTTPCacheName    = "http-cas"

	// DefaultHTTPCacheMaxBytes bounds remote HTTP CAS GET responses (512 MiB).
	DefaultHTTPCacheMaxBytes int64 = 512 << 20
	// DefaultHTTPCacheTimeout is the default client timeout when HTTPCacheConfig.Client is nil.
	DefaultHTTPCacheTimeout = 2 * time.Minute

	maxHTTPErrorBodyBytes = 4096
)

// Compile-time interface assertions.
var (
	_ fabric.CacheStore = (*LocalFSCache)(nil)
	_ fabric.CacheStore = (*HTTPCache)(nil)
)

// LocalFSCache implements [fabric.CacheStore] backed by a local filesystem
// directory tree with fail-closed key validation, Linux FICLONE CoW reflink
// acceleration (with transparent io.Copy fallback), atomic temp-file + rename
// writes, SHA-256 verification, and bounded LRU max-size eviction.
//
// Artifacts are stored under:
//   - <root>/<namespace>/<name>/<digest>.blob when key.Digest is non-empty
//   - <root>/<namespace>/<name>.blob when key.Digest is empty
type LocalFSCache struct {
	root     string
	name     string
	maxBytes int64

	lruMu  sync.Mutex
	lruSeq uint64
	access map[string]uint64
}

// NewLocalFSCache creates a [LocalFSCache] rooted at root with unbounded size.
func NewLocalFSCache(root string) (*LocalFSCache, error) {
	return NewLocalFSCacheWithLimit(root, 0)
}

// NewLocalFSCacheWithLimit creates a [LocalFSCache] rooted at root with a
// bounded LRU eviction limit maxBytes (<= 0 disables eviction).
func NewLocalFSCacheWithLimit(root string, maxBytes int64) (*LocalFSCache, error) {
	trimmed := strings.TrimSpace(root)
	if trimmed == "" {
		return nil, errors.New("machine: local fs cache root is required")
	}
	if maxBytes < 0 {
		return nil, errors.New("machine: local fs cache maxBytes must be non-negative")
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("machine: resolve local fs cache root: %w", err)
	}
	return &LocalFSCache{
		root:     filepath.Clean(abs),
		name:     defaultLocalFSCacheName,
		maxBytes: maxBytes,
		access:   make(map[string]uint64),
	}, nil
}

// MaxBytes returns the configured LRU size limit in bytes (0 means unbounded).
func (c *LocalFSCache) MaxBytes() int64 {
	if c == nil {
		return 0
	}
	c.lruMu.Lock()
	defer c.lruMu.Unlock()
	return c.maxBytes
}

// SetMaxBytes updates the LRU eviction limit (<= 0 disables eviction).
func (c *LocalFSCache) SetMaxBytes(maxBytes int64) {
	if c == nil || maxBytes < 0 {
		return
	}
	c.lruMu.Lock()
	c.maxBytes = maxBytes
	c.lruMu.Unlock()
}

// Name implements [fabric.CacheStore].
func (c *LocalFSCache) Name() string {
	if c == nil || c.name == "" {
		return defaultLocalFSCacheName
	}
	return c.name
}

// Root returns the cleaned absolute root directory of the cache.
func (c *LocalFSCache) Root() string {
	if c == nil {
		return ""
	}
	return c.root
}

// Get implements [fabric.CacheStore], returning [fabric.ErrCacheMiss] when
// absent and [fabric.ErrDigestMismatch] if stored bytes disagree with key.Digest.
func (c *LocalFSCache) Get(ctx context.Context, key fabric.CacheKey, dst io.Writer) (fabric.CacheEntry, error) {
	if c == nil {
		return fabric.CacheEntry{}, errors.New("machine: nil local fs cache")
	}
	if dst == nil {
		return fabric.CacheEntry{}, errors.New("machine: nil destination writer")
	}
	if err := ctx.Err(); err != nil {
		return fabric.CacheEntry{}, err
	}

	_, relPath, digest, err := localCachePaths(key)
	if err != nil {
		return fabric.CacheEntry{}, err
	}

	root, err := os.OpenRoot(c.root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fabric.CacheEntry{}, fabric.ErrCacheMiss
		}
		return fabric.CacheEntry{}, fmt.Errorf("machine: open local cache root: %w", err)
	}
	defer func() { _ = root.Close() }()

	f, err := root.Open(relPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fabric.CacheEntry{}, fabric.ErrCacheMiss
		}
		return fabric.CacheEntry{}, fmt.Errorf("machine: open local cache entry %s: %w", key.String(), err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: stat local cache entry %s: %w", key.String(), err)
	}
	if !info.Mode().IsRegular() {
		return fabric.CacheEntry{}, fmt.Errorf("machine: local cache entry %s is not a regular file", key.String())
	}

	h := sha256.New()
	var n int64
	dstFile, isFile := dst.(*os.File)
	if isFile && tryReflink(dstFile, f) == nil {
		// Reflink succeeded; verify SHA-256 directly over source bytes.
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			_ = dstFile.Truncate(0)
			_, _ = dstFile.Seek(0, io.SeekStart)
			return fabric.CacheEntry{}, fmt.Errorf("machine: rewind local cache entry %s: %w", key.String(), err)
		}
		n, err = io.Copy(h, ctxReader{ctx: ctx, r: f})
		if err != nil {
			_ = dstFile.Truncate(0)
			_, _ = dstFile.Seek(0, io.SeekStart)
			return fabric.CacheEntry{}, fmt.Errorf("machine: hash reflinked cache entry %s: %w", key.String(), err)
		}
	} else {
		n, err = io.Copy(io.MultiWriter(dst, h), ctxReader{ctx: ctx, r: f})
		if err != nil {
			if isFile && dstFile != nil {
				_ = dstFile.Truncate(0)
				_, _ = dstFile.Seek(0, io.SeekStart)
			}
			return fabric.CacheEntry{}, fmt.Errorf("machine: read local cache entry %s: %w", key.String(), err)
		}
	}
	gotDigest := hex.EncodeToString(h.Sum(nil))
	if digest != "" && !strings.EqualFold(gotDigest, digest) {
		if isFile && dstFile != nil {
			_ = dstFile.Truncate(0)
			_, _ = dstFile.Seek(0, io.SeekStart)
		}
		return fabric.CacheEntry{}, fmt.Errorf("%w: local cache %s expected %s, got %s", fabric.ErrDigestMismatch, key.String(), digest, gotDigest)
	}
	c.touchAccess(relPath)
	return fabric.CacheEntry{
		Key:    key,
		SHA256: gotDigest,
		Size:   n,
		Tier:   c.Name(),
	}, nil
}

// GetToFile implements [fabric.FileCacheStore], preserving zero-copy CoW
// reflink directly into dst when invoked through [fabric.TieredCache.Resolve].
func (c *LocalFSCache) GetToFile(ctx context.Context, key fabric.CacheKey, dst *os.File) (fabric.CacheEntry, error) {
	return c.Get(ctx, key, dst)
}

// Put implements [fabric.CacheStore], computing SHA-256 while writing to a
// temporary file in the target directory and atomically renaming into place
// only after verification succeeds.
func (c *LocalFSCache) Put(ctx context.Context, key fabric.CacheKey, src io.Reader) (fabric.CacheEntry, error) {
	if c == nil {
		return fabric.CacheEntry{}, errors.New("machine: nil local fs cache")
	}
	if src == nil {
		return fabric.CacheEntry{}, errors.New("machine: nil source reader")
	}
	if err := ctx.Err(); err != nil {
		return fabric.CacheEntry{}, err
	}

	parentRel, relPath, digest, err := localCachePaths(key)
	if err != nil {
		return fabric.CacheEntry{}, err
	}

	if err := os.MkdirAll(c.root, 0o750); err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: create local cache root: %w", err)
	}

	root, err := os.OpenRoot(c.root)
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: open local cache root: %w", err)
	}
	defer func() { _ = root.Close() }()

	if err := root.MkdirAll(parentRel, 0o750); err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: create local cache directory %q: %w", parentRel, err)
	}

	token, err := randomHex(16)
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: generate cache temp name: %w", err)
	}
	tmpRel := filepath.Join(parentRel, ".cas-tmp-"+token)
	tmp, err := root.OpenFile(tmpRel, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: create local cache temp file: %w", err)
	}
	keep := false
	defer func() {
		if !keep {
			_ = root.Remove(tmpRel)
		}
	}()

	h := sha256.New()
	var (
		n       int64
		copyErr error
	)
	if srcFile, ok := src.(*os.File); ok && tryReflink(tmp, srcFile) == nil {
		if _, err := srcFile.Seek(0, io.SeekStart); err != nil {
			_ = tmp.Close()
			return fabric.CacheEntry{}, fmt.Errorf("machine: rewind source for reflink %s: %w", key.String(), err)
		}
		n, copyErr = io.Copy(h, ctxReader{ctx: ctx, r: srcFile})
	} else {
		n, copyErr = io.Copy(io.MultiWriter(tmp, h), ctxReader{ctx: ctx, r: src})
	}
	if copyErr != nil {
		_ = tmp.Close()
		return fabric.CacheEntry{}, fmt.Errorf("machine: write local cache entry %s: %w", key.String(), copyErr)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fabric.CacheEntry{}, fmt.Errorf("machine: sync local cache entry %s: %w", key.String(), err)
	}
	if err := tmp.Close(); err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: close local cache entry %s: %w", key.String(), err)
	}

	gotDigest := hex.EncodeToString(h.Sum(nil))
	if digest != "" && !strings.EqualFold(gotDigest, digest) {
		return fabric.CacheEntry{}, fmt.Errorf("%w: local cache put %s expected %s, got %s", fabric.ErrDigestMismatch, key.String(), digest, gotDigest)
	}

	if err := root.Rename(tmpRel, relPath); err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: commit local cache entry %s: %w", key.String(), err)
	}
	keep = true
	c.touchAccess(relPath)
	c.evictLRU(relPath)

	return fabric.CacheEntry{
		Key:    key,
		SHA256: gotDigest,
		Size:   n,
		Tier:   c.Name(),
	}, nil
}

func (c *LocalFSCache) touchAccess(relPath string) {
	if c == nil {
		return
	}
	norm := filepath.ToSlash(relPath)
	c.lruMu.Lock()
	if c.access == nil {
		c.access = make(map[string]uint64)
	}
	c.lruSeq++
	c.access[norm] = c.lruSeq
	c.lruMu.Unlock()
	now := time.Now()
	_ = os.Chtimes(filepath.Join(c.root, relPath), now, now)
}

func (c *LocalFSCache) evictLRU(keepRel string) {
	if c == nil {
		return
	}
	c.lruMu.Lock()
	limit := c.maxBytes
	if limit <= 0 {
		c.lruMu.Unlock()
		return
	}
	accessSnap := maps.Clone(c.access)
	c.lruMu.Unlock()

	type blobEntry struct {
		rel     string
		abs     string
		size    int64
		seq     uint64
		modTime time.Time
	}
	var entries []blobEntry
	var total int64
	_ = filepath.WalkDir(c.root, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".blob") {
			if info, infoErr := d.Info(); infoErr == nil && info.Mode().IsRegular() {
				if rel, relErr := filepath.Rel(c.root, p); relErr == nil {
					norm := filepath.ToSlash(rel)
					entries = append(entries, blobEntry{
						rel:     norm,
						abs:     p,
						size:    info.Size(),
						seq:     accessSnap[norm],
						modTime: info.ModTime(),
					})
					total += info.Size()
				}
			}
		}
		return nil
	})
	if total <= limit {
		return
	}

	keepNorm := filepath.ToSlash(keepRel)
	slices.SortFunc(entries, func(a, b blobEntry) int {
		if a.seq != b.seq {
			if a.seq < b.seq {
				return -1
			}
			return 1
		}
		if !a.modTime.Equal(b.modTime) {
			if a.modTime.Before(b.modTime) {
				return -1
			}
			return 1
		}
		return strings.Compare(a.rel, b.rel)
	})

	for _, e := range entries {
		if total <= limit {
			break
		}
		if e.rel == keepNorm {
			continue
		}
		if err := os.Remove(e.abs); err == nil {
			total -= e.size
			c.lruMu.Lock()
			delete(c.access, e.rel)
			c.lruMu.Unlock()
		}
	}
}

// HTTPCacheConfig configures an [HTTPCache] remote L2 CAS store.
type HTTPCacheConfig struct {
	// BaseURL is the base HTTP(S) URL of the CAS endpoint.
	BaseURL string
	// Name optionally overrides the store name reported in CacheEntry.Tier.
	// Defaults to "http-cas".
	Name string
	// BearerToken optionally sets Authorization: Bearer <token> on requests.
	BearerToken secret.Secret
	// TokenFunc optionally resolves a fresh bearer token per request (takes
	// precedence over BearerToken).
	TokenFunc func(ctx context.Context) (string, error)
	// MaxBytes bounds GET response payload sizes. Defaults to DefaultHTTPCacheMaxBytes.
	MaxBytes int64
	// Client optionally overrides the HTTP client. Defaults to an http.Client
	// with DefaultHTTPCacheTimeout.
	Client *http.Client
}

// HTTPCache implements [fabric.CacheStore] over HTTP GET/PUT endpoints at
// <baseURL>/<namespace>/<name>[/<digest>] with optional bearer authentication,
// bounded responses, and SHA-256 verification.
type HTTPCache struct {
	baseURL     string
	name        string
	bearerToken secret.Secret
	tokenFunc   func(ctx context.Context) (string, error)
	maxBytes    int64
	client      *http.Client
}

// NewHTTPCache constructs a validated [HTTPCache].
func NewHTTPCache(cfg HTTPCacheConfig) (*HTTPCache, error) {
	rawURL := strings.TrimSpace(cfg.BaseURL)
	if rawURL == "" {
		return nil, errors.New("machine: http cache base URL is required")
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("machine: invalid http cache base URL: %w", err)
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("machine: http cache base URL %q must use http or https with a host", rawURL)
	}
	if cfg.MaxBytes < 0 {
		return nil, errors.New("machine: http cache max_bytes must be non-negative")
	}
	maxBytes := cfg.MaxBytes
	if maxBytes == 0 {
		maxBytes = DefaultHTTPCacheMaxBytes
	}
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = defaultHTTPCacheName
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{Timeout: DefaultHTTPCacheTimeout}
	}
	return &HTTPCache{
		baseURL:     strings.TrimRight(u.String(), "/"),
		name:        name,
		bearerToken: cfg.BearerToken,
		tokenFunc:   cfg.TokenFunc,
		maxBytes:    maxBytes,
		client:      client,
	}, nil
}

// Name implements [fabric.CacheStore].
func (c *HTTPCache) Name() string {
	if c == nil || c.name == "" {
		return defaultHTTPCacheName
	}
	return c.name
}

// Get implements [fabric.CacheStore] via HTTP GET <baseURL>/<namespace>/<name>[/<digest>].
func (c *HTTPCache) Get(ctx context.Context, key fabric.CacheKey, dst io.Writer) (fabric.CacheEntry, error) {
	if c == nil {
		return fabric.CacheEntry{}, errors.New("machine: nil http cache")
	}
	if dst == nil {
		return fabric.CacheEntry{}, errors.New("machine: nil destination writer")
	}
	ns, name, digest, err := validateStrictCacheKey(key)
	if err != nil {
		return fabric.CacheEntry{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.blobURL(ns, name, digest), nil)
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: build http cache GET request: %w", err)
	}
	if err := c.applyAuth(ctx, req); err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: http cache GET auth: %w", err)
	}

	resp, err := c.client.Do(req) // #nosec G704 -- URL is operator-configured and key segments are strictly validated and path-escaped
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: http cache GET %s: %w", key.String(), err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxHTTPErrorBodyBytes))
		return fabric.CacheEntry{}, fabric.ErrCacheMiss
	}
	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, maxHTTPErrorBodyBytes))
		return fabric.CacheEntry{}, fmt.Errorf("machine: http cache GET %s: unexpected status %d: %s", key.String(), resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	if resp.ContentLength > c.maxBytes {
		return fabric.CacheEntry{}, fmt.Errorf("machine: http cache GET %s: response size %d exceeds limit %d", key.String(), resp.ContentLength, c.maxBytes)
	}

	h := sha256.New()
	limited := io.LimitReader(resp.Body, c.maxBytes)
	n, err := io.Copy(io.MultiWriter(dst, h), limited)
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: read http cache GET %s: %w", key.String(), err)
	}
	if n == c.maxBytes {
		var probe [1]byte
		extra, _ := resp.Body.Read(probe[:])
		if extra > 0 {
			return fabric.CacheEntry{}, fmt.Errorf("machine: http cache GET %s: response exceeds limit %d bytes", key.String(), c.maxBytes)
		}
	}

	gotDigest := hex.EncodeToString(h.Sum(nil))
	if digest != "" && !strings.EqualFold(gotDigest, digest) {
		return fabric.CacheEntry{}, fmt.Errorf("%w: http cache %s expected %s, got %s", fabric.ErrDigestMismatch, key.String(), digest, gotDigest)
	}
	if hdr := strings.TrimSpace(resp.Header.Get("X-Content-SHA256")); hdr != "" && !strings.EqualFold(gotDigest, hdr) {
		return fabric.CacheEntry{}, fmt.Errorf("%w: http cache %s header claimed %s, got %s", fabric.ErrDigestMismatch, key.String(), hdr, gotDigest)
	}

	return fabric.CacheEntry{
		Key:    key,
		SHA256: gotDigest,
		Size:   n,
		Tier:   c.Name(),
	}, nil
}

func (c *HTTPCache) applyAuth(ctx context.Context, req *http.Request) error {
	if c.tokenFunc != nil {
		tok, err := c.tokenFunc(ctx)
		if err != nil {
			return err
		}
		tok = strings.TrimSpace(tok)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return nil
	}
	if tok := strings.TrimSpace(c.bearerToken.Expose()); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	return nil
}

// Put implements [fabric.CacheStore] via HTTP PUT <baseURL>/<namespace>/<name>[/<digest>].
// It spools the payload to a temporary file to compute and verify SHA-256 and
// set an exact Content-Length before transmitting.
func (c *HTTPCache) Put(ctx context.Context, key fabric.CacheKey, src io.Reader) (fabric.CacheEntry, error) {
	if c == nil {
		return fabric.CacheEntry{}, errors.New("machine: nil http cache")
	}
	if src == nil {
		return fabric.CacheEntry{}, errors.New("machine: nil source reader")
	}
	if err := ctx.Err(); err != nil {
		return fabric.CacheEntry{}, err
	}
	ns, name, digest, err := validateStrictCacheKey(key)
	if err != nil {
		return fabric.CacheEntry{}, err
	}

	spool, err := os.CreateTemp("", "ao-http-cas-put-*")
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: create http cache upload spool: %w", err)
	}
	spoolPath := spool.Name()
	defer func() {
		_ = spool.Close()
		_ = os.Remove(spoolPath)
	}()

	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(spool, h), ctxReader{ctx: ctx, r: src})
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: spool http cache PUT %s: %w", key.String(), err)
	}
	gotDigest := hex.EncodeToString(h.Sum(nil))
	if digest != "" && !strings.EqualFold(gotDigest, digest) {
		return fabric.CacheEntry{}, fmt.Errorf("%w: http cache put %s expected %s, got %s", fabric.ErrDigestMismatch, key.String(), digest, gotDigest)
	}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: rewind http cache upload spool: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.blobURL(ns, name, digest), spool)
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: build http cache PUT request: %w", err)
	}
	req.ContentLength = n
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-Content-SHA256", gotDigest)
	if err := c.applyAuth(ctx, req); err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: http cache PUT auth: %w", err)
	}

	resp, err := c.client.Do(req) // #nosec G704 -- URL is operator-configured and key segments are strictly validated and path-escaped
	if err != nil {
		return fabric.CacheEntry{}, fmt.Errorf("machine: http cache PUT %s: %w", key.String(), err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, maxHTTPErrorBodyBytes))
		return fabric.CacheEntry{}, fmt.Errorf("machine: http cache PUT %s: unexpected status %d: %s", key.String(), resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxHTTPErrorBodyBytes))

	return fabric.CacheEntry{
		Key:    key,
		SHA256: gotDigest,
		Size:   n,
		Tier:   c.Name(),
	}, nil
}

func (c *HTTPCache) blobURL(ns, name, digest string) string {
	parts := []string{url.PathEscape(ns), url.PathEscape(name)}
	if digest != "" {
		parts = append(parts, url.PathEscape(digest))
	}
	return c.baseURL + "/" + strings.Join(parts, "/")
}

func validateStrictCacheKey(key fabric.CacheKey) (ns, name, digest string, err error) {
	if err := key.Validate(); err != nil {
		return "", "", "", err
	}
	for _, pair := range []struct {
		field string
		val   string
	}{
		{"namespace", key.Namespace},
		{"name", key.Name},
	} {
		if pair.val != strings.TrimSpace(pair.val) {
			return "", "", "", fmt.Errorf("machine: cache key %s %q must not have leading or trailing whitespace", pair.field, pair.val)
		}
		if pair.val == "." || pair.val == ".." || strings.Contains(pair.val, "..") || strings.ContainsAny(pair.val, `/\`) {
			return "", "", "", fmt.Errorf("machine: cache key %s %q contains invalid path segment", pair.field, pair.val)
		}
		for _, r := range pair.val {
			if r < 0x20 || r == 0x7f {
				return "", "", "", fmt.Errorf("machine: cache key %s %q contains control character", pair.field, pair.val)
			}
		}
	}
	if key.Digest != "" {
		if key.Digest != strings.TrimSpace(key.Digest) {
			return "", "", "", fmt.Errorf("machine: cache key digest %q must not have leading or trailing whitespace", key.Digest)
		}
		digest = strings.ToLower(key.Digest)
	}
	return key.Namespace, key.Name, digest, nil
}

func localCachePaths(key fabric.CacheKey) (parentRel, relPath, digest string, err error) {
	ns, name, digest, err := validateStrictCacheKey(key)
	if err != nil {
		return "", "", "", err
	}
	if digest != "" {
		parentRel = filepath.Join(ns, name)
		relPath = filepath.Join(parentRel, digest+".blob")
	} else {
		parentRel = ns
		relPath = filepath.Join(ns, name+".blob")
	}
	if filepath.IsAbs(relPath) || relPath == "." || strings.HasPrefix(relPath, "..") {
		return "", "", "", fmt.Errorf("machine: unsafe cache path %q", relPath)
	}
	return parentRel, relPath, digest, nil
}

func randomHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
