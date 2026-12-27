package fabric

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
)

// ErrCacheMiss indicates a CAS key is absent from a cache tier.
var ErrCacheMiss = errors.New("fabric: cache miss")

// ErrDigestMismatch indicates a fetched artifact failed SHA-256 verification.
var ErrDigestMismatch = errors.New("fabric: cache digest mismatch")

// CacheKey uniquely identifies a content-addressed cache artifact.
type CacheKey struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Digest    string `json:"digest"` // lowercase hex SHA-256 (optional when querying mutable tags)
}

// Validate checks that k is safe for filesystem and URL paths.
func (k CacheKey) Validate() error {
	for _, pair := range []struct {
		field string
		val   string
	}{
		{"namespace", k.Namespace},
		{"name", k.Name},
	} {
		v := strings.TrimSpace(pair.val)
		if v == "" || strings.Contains(v, "..") || strings.ContainsAny(v, `/\`) {
			return fmt.Errorf("fabric: invalid cache key %s %q", pair.field, pair.val)
		}
	}
	if d := strings.TrimSpace(k.Digest); d != "" {
		if len(d) != 64 {
			return fmt.Errorf("fabric: invalid sha256 digest length %d", len(d))
		}
		if _, err := hex.DecodeString(d); err != nil {
			return fmt.Errorf("fabric: invalid sha256 digest hex: %w", err)
		}
	}
	return nil
}

// String returns a canonical "namespace/name[@digest]" identifier.
func (k CacheKey) String() string {
	base := k.Namespace + "/" + k.Name
	if k.Digest != "" {
		return base + "@" + k.Digest
	}
	return base
}

// CacheEntry describes a stored CAS artifact.
type CacheEntry struct {
	Key    CacheKey
	SHA256 string
	Size   int64
	Tier   string
}

// CacheStore is a single tier in the L1 -> L2 -> L3 content-addressed cache
// hierarchy (converging with ai-workers pkg/cache).
type CacheStore interface {
	Name() string
	Get(ctx context.Context, key CacheKey, dst io.Writer) (CacheEntry, error)
	Put(ctx context.Context, key CacheKey, src io.Reader) (CacheEntry, error)
}

// TieredCache orchestrates L1 (node-local reflink/filesystem) -> L2 (remote
// S3/HTTP CAS) lookups with mandatory SHA-256 verification and automatic L1
// promotion on L2 hits.
type TieredCache struct {
	L1     CacheStore
	L2     CacheStore
	Logger *slog.Logger
}

func (t *TieredCache) logger() *slog.Logger {
	if t != nil && t.Logger != nil {
		return t.Logger
	}
	return slog.Default()
}

// Resolve attempts L1, then L2 (promoting verified L2 hits into L1), and
// returns ErrCacheMiss when both tiers miss so callers fall back to L3 cold
// build cleanly.
func (t *TieredCache) Resolve(ctx context.Context, key CacheKey, dst io.Writer) (CacheEntry, error) {
	if err := key.Validate(); err != nil {
		return CacheEntry{}, err
	}
	if t == nil || (t.L1 == nil && t.L2 == nil) {
		return CacheEntry{}, ErrCacheMiss
	}

	if t.L1 != nil {
		entry, err := verifiedGet(ctx, t.L1, key, dst)
		if err == nil {
			entry.Tier = "L1:" + t.L1.Name()
			return entry, nil
		}
		if !errors.Is(err, ErrCacheMiss) {
			return CacheEntry{}, err
		}
	}

	if t.L2 != nil {
		if t.L1 != nil {
			// Buffer L2 into a temporary file and verify its SHA-256 digest
			// completely BEFORE promoting into L1 or writing to dst so
			// corrupted L2 bytes can never poison L1.
			tmp, err := os.CreateTemp("", "fabric-l2-verify-*")
			if err != nil {
				return CacheEntry{}, fmt.Errorf("fabric: create staging file for L2 verification: %w", err)
			}
			tmpPath := tmp.Name()
			defer func() {
				_ = tmp.Close()
				_ = os.Remove(tmpPath)
			}()

			entry, err := verifiedGet(ctx, t.L2, key, tmp)
			if err != nil {
				return CacheEntry{}, err
			}

			if _, err := tmp.Seek(0, io.SeekStart); err != nil {
				return CacheEntry{}, fmt.Errorf("fabric: rewind verified L2 artifact: %w", err)
			}
			if _, promoteErr := t.L1.Put(ctx, key, tmp); promoteErr != nil {
				t.logger().Warn("fabric: L1 promotion failed after verified L2 hit",
					slog.String("key", key.String()),
					slog.String("l1", t.L1.Name()),
					slog.String("error", promoteErr.Error()),
				)
			}

			if _, err := tmp.Seek(0, io.SeekStart); err != nil {
				return CacheEntry{}, fmt.Errorf("fabric: rewind verified L2 artifact for destination: %w", err)
			}
			if _, err := io.Copy(dst, tmp); err != nil {
				return CacheEntry{}, fmt.Errorf("fabric: copy verified L2 artifact to destination: %w", err)
			}

			entry.Tier = "L2:" + t.L2.Name()
			return entry, nil
		}
		entry, err := verifiedGet(ctx, t.L2, key, dst)
		if err != nil {
			return CacheEntry{}, err
		}
		entry.Tier = "L2:" + t.L2.Name()
		return entry, nil
	}

	return CacheEntry{}, ErrCacheMiss
}

// Publish writes an artifact through L1 and (when configured) L2.
func (t *TieredCache) Publish(ctx context.Context, key CacheKey, openSrc func() (io.ReadCloser, error)) (CacheEntry, error) {
	if err := key.Validate(); err != nil {
		return CacheEntry{}, err
	}
	if t == nil || (t.L1 == nil && t.L2 == nil) {
		return CacheEntry{}, errors.New("fabric: no cache tiers configured")
	}
	var last CacheEntry
	for _, store := range []CacheStore{t.L1, t.L2} {
		if store == nil {
			continue
		}
		rc, err := openSrc()
		if err != nil {
			return CacheEntry{}, err
		}
		entry, putErr := store.Put(ctx, key, rc)
		_ = rc.Close()
		if putErr != nil {
			return CacheEntry{}, fmt.Errorf("fabric: publish to %s: %w", store.Name(), putErr)
		}
		last = entry
	}
	return last, nil
}

// FileCacheStore is an optional CacheStore extension enabling zero-copy
// reflink/CoW materialization directly into a destination *os.File while still
// verifying SHA-256 integrity.
type FileCacheStore interface {
	GetToFile(ctx context.Context, key CacheKey, dst *os.File) (CacheEntry, error)
}

func verifiedGet(ctx context.Context, store CacheStore, key CacheKey, dst io.Writer) (CacheEntry, error) {
	if dstFile, ok := dst.(*os.File); ok {
		if fstore, fok := store.(FileCacheStore); fok {
			entry, err := fstore.GetToFile(ctx, key, dstFile)
			if err != nil {
				return CacheEntry{}, err
			}
			if key.Digest != "" && !strings.EqualFold(entry.SHA256, key.Digest) {
				_ = dstFile.Truncate(0)
				_, _ = dstFile.Seek(0, io.SeekStart)
				return CacheEntry{}, fmt.Errorf("%w: key %s expected %s, got %s", ErrDigestMismatch, key.String(), key.Digest, entry.SHA256)
			}
			return entry, nil
		}
	}
	h := sha256.New()
	cw := &countingWriter{w: io.MultiWriter(dst, h)}
	entry, err := store.Get(ctx, key, cw)
	if err != nil {
		return CacheEntry{}, err
	}
	gotDigest := hex.EncodeToString(h.Sum(nil))
	if key.Digest != "" && !strings.EqualFold(gotDigest, key.Digest) {
		return CacheEntry{}, fmt.Errorf("%w: key %s expected %s, got %s", ErrDigestMismatch, key.String(), key.Digest, gotDigest)
	}
	if entry.SHA256 != "" && !strings.EqualFold(gotDigest, entry.SHA256) {
		return CacheEntry{}, fmt.Errorf("%w: store %s claimed %s, got %s", ErrDigestMismatch, store.Name(), entry.SHA256, gotDigest)
	}
	entry.SHA256 = gotDigest
	entry.Size = cw.n
	return entry, nil
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}
