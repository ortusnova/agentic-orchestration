package fabric

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
)

type spyPutStore struct {
	*memCacheStore
	putCalls atomic.Int32
	putErr   error
}

func (s *spyPutStore) Put(ctx context.Context, key CacheKey, src io.Reader) (CacheEntry, error) {
	s.putCalls.Add(1)
	if s.putErr != nil {
		return CacheEntry{}, s.putErr
	}
	return s.memCacheStore.Put(ctx, key, src)
}

func TestTieredCache_CorruptedL2NeverPoisonsL1(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	l1 := &spyPutStore{memCacheStore: newMemCacheStore("local-l1")}
	l2 := newMemCacheStore("remote-l2")

	goodBytes := []byte("verified-artifact-payload")
	sum := sha256.Sum256(goodBytes)
	key := CacheKey{
		Namespace: "packs",
		Name:      "go-pack",
		Digest:    hex.EncodeToString(sum[:]),
	}

	if _, err := l2.Put(ctx, key, bytes.NewReader(goodBytes)); err != nil {
		t.Fatalf("seed L2: %v", err)
	}
	// Corrupt L2 responses so SHA-256 verification fails.
	l2.corrupt = true

	tc := &TieredCache{L1: l1, L2: l2}
	var dst bytes.Buffer
	if _, err := tc.Resolve(ctx, key, &dst); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("Resolve(corrupted L2) err = %v, want ErrDigestMismatch", err)
	}

	if got := l1.putCalls.Load(); got != 0 {
		t.Fatalf("L1.Put was called %d times on corrupted L2 bytes; want 0 (L1 must never be poisoned)", got)
	}
	if dst.Len() != 0 {
		t.Fatalf("dst received %d unverified bytes on corrupted L2 response; want 0", dst.Len())
	}

	// Verify L1 remains clean (cache miss on L1 directly).
	var check bytes.Buffer
	if _, err := l1.Get(ctx, key, &check); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("L1.Get after corrupted L2 err = %v, want ErrCacheMiss", err)
	}
}

func TestTieredCache_L1PromoteFailureLogsAndReturnsVerifiedL2(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	l1 := &spyPutStore{
		memCacheStore: newMemCacheStore("local-l1"),
		putErr:        errors.New("disk full"),
	}
	l2 := newMemCacheStore("remote-l2")

	goodBytes := []byte("valid-l2-bytes")
	sum := sha256.Sum256(goodBytes)
	key := CacheKey{
		Namespace: "packs",
		Name:      "go-pack",
		Digest:    hex.EncodeToString(sum[:]),
	}
	if _, err := l2.Put(ctx, key, bytes.NewReader(goodBytes)); err != nil {
		t.Fatalf("seed L2: %v", err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	tc := &TieredCache{L1: l1, L2: l2, Logger: logger}

	var dst bytes.Buffer
	entry, err := tc.Resolve(ctx, key, &dst)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if entry.Tier != "L2:remote-l2" || !bytes.Equal(dst.Bytes(), goodBytes) {
		t.Fatalf("unexpected entry=%+v dst=%q", entry, dst.String())
	}
	if !strings.Contains(logBuf.String(), "disk full") {
		t.Fatalf("expected L1 promotion failure to be logged, got logs: %q", logBuf.String())
	}
}
