package engineering

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

func sha256HexBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestControlPlaneBundlesCacheTenantIsolationAndMutableDigestBusting(t *testing.T) {
	t.Parallel()

	var (
		mu       sync.RWMutex
		byTenant = map[string][]byte{
			"tenant-a": []byte("tenant-a-bundle-v1"),
			"tenant-b": []byte("tenant-b-bundle-v1"),
		}
		getCalls atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tid := r.Header.Get(cp.HeaderTenantID)
		if tid == "tenant-denied" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		mu.RLock()
		data, ok := byTenant[tid]
		mu.RUnlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set(cp.HeaderContentSHA256, sha256HexBytes(data))
		w.Header().Set("Content-Type", "application/octet-stream")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		getCalls.Add(1)
		_, _ = w.Write(data)
	}))
	defer srv.Close()

	l1, err := machine.NewLocalFSCache(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatalf("NewLocalFSCache: %v", err)
	}
	bundles := &ControlPlaneBundles{
		Client: &cp.BundleClient{
			BaseURL:     srv.URL,
			HTTP:        srv.Client(),
			BearerToken: secret.New("worker-tok"),
		},
		Cache: &fabric.TieredCache{L1: l1},
	}

	const snapRef = "ws-shared/snapshots/latest.bundle"
	ws := WorkstreamKey{WorkstreamID: "ws-shared"}

	// 1. Tenant A fetches snapshot -> GET #1 populates tenant-a cache entry.
	var outA1 bytes.Buffer
	if err := bundles.FetchBundle(cp.WithTenantID(context.Background(), "tenant-a"), ws, snapRef, &outA1); err != nil {
		t.Fatalf("tenant-a first fetch: %v", err)
	}
	if outA1.String() != "tenant-a-bundle-v1" {
		t.Fatalf("tenant-a first fetch = %q, want tenant-a-bundle-v1", outA1.String())
	}
	if got := getCalls.Load(); got != 1 {
		t.Fatalf("getCalls after tenant-a #1 = %d, want 1", got)
	}

	// 2. Tenant A fetches same digest again -> served from L1 cache (still 1 GET!).
	var outA2 bytes.Buffer
	if err := bundles.FetchBundle(cp.WithTenantID(context.Background(), "tenant-a"), ws, snapRef, &outA2); err != nil {
		t.Fatalf("tenant-a second fetch: %v", err)
	}
	if outA2.String() != "tenant-a-bundle-v1" {
		t.Fatalf("tenant-a second fetch = %q, want tenant-a-bundle-v1", outA2.String())
	}
	if got := getCalls.Load(); got != 1 {
		t.Fatalf("expected cache hit for tenant-a #2 (getCalls=1), got %d", got)
	}

	// 3. Tenant B fetches the EXACT SAME snapshotRef -> MUST NOT read tenant-a's cached bundle!
	var outB bytes.Buffer
	if err := bundles.FetchBundle(cp.WithTenantID(context.Background(), "tenant-b"), ws, snapRef, &outB); err != nil {
		t.Fatalf("tenant-b fetch: %v", err)
	}
	if outB.String() != "tenant-b-bundle-v1" {
		t.Fatalf("tenant-b got cross-tenant cached payload %q, want tenant-b-bundle-v1", outB.String())
	}
	if got := getCalls.Load(); got != 2 {
		t.Fatalf("getCalls after tenant-b = %d, want 2", got)
	}

	// 4. Unauthorized tenant-denied fails closed on HEAD before touching the cache.
	var outDenied bytes.Buffer
	if err := bundles.FetchBundle(cp.WithTenantID(context.Background(), "tenant-denied"), ws, snapRef, &outDenied); err == nil {
		t.Fatal("expected HTTP 403 tenant to fail closed on HEAD")
	}
	if outDenied.Len() != 0 {
		t.Fatalf("unauthorized fetch wrote %d bytes", outDenied.Len())
	}

	// 5. Mutable snapshot updated on server with new X-Content-SHA256 -> busts cache and returns v2!
	mu.Lock()
	byTenant["tenant-a"] = []byte("tenant-a-bundle-v2-updated")
	mu.Unlock()

	var outA3 bytes.Buffer
	if err := bundles.FetchBundle(cp.WithTenantID(context.Background(), "tenant-a"), ws, snapRef, &outA3); err != nil {
		t.Fatalf("tenant-a v2 fetch: %v", err)
	}
	if outA3.String() != "tenant-a-bundle-v2-updated" {
		t.Fatalf("mutable snapshot returned stale payload %q, want tenant-a-bundle-v2-updated", outA3.String())
	}
	if got := getCalls.Load(); got != 3 {
		t.Fatalf("getCalls after mutable digest update = %d, want 3", got)
	}
}

type partialWriteFailingCache struct{}

func (partialWriteFailingCache) Name() string { return "failing-partial" }
func (partialWriteFailingCache) Get(_ context.Context, _ fabric.CacheKey, dst io.Writer) (fabric.CacheEntry, error) {
	_, _ = dst.Write([]byte("CORRUPT-PARTIAL-BYTES-"))
	return fabric.CacheEntry{}, errors.New("simulated mid-stream cache I/O failure")
}
func (partialWriteFailingCache) Put(_ context.Context, key fabric.CacheKey, src io.Reader) (fabric.CacheEntry, error) {
	n, _ := io.Copy(io.Discard, src)
	return fabric.CacheEntry{Key: key, Size: n, Tier: "failing-partial"}, nil
}

func TestControlPlaneBundlesCachePartialResolveFailureDoesNotCorruptOutput(t *testing.T) {
	t.Parallel()

	want := []byte("authoritative-clean-bundle-payload")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(cp.HeaderContentSHA256, sha256HexBytes(want))
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = w.Write(want)
	}))
	defer srv.Close()

	bundles := &ControlPlaneBundles{
		Client: &cp.BundleClient{
			BaseURL:     srv.URL,
			HTTP:        srv.Client(),
			BearerToken: secret.New("worker-tok"),
			TenantID:    "tenant-clean",
		},
		Cache: &fabric.TieredCache{L1: partialWriteFailingCache{}},
	}

	var out bytes.Buffer
	if err := bundles.FetchBundle(context.Background(), WorkstreamKey{WorkstreamID: "ws-clean"}, "ws-clean/snapshots/s1.bundle", &out); err != nil {
		t.Fatalf("FetchBundle: %v", err)
	}
	if !bytes.Equal(out.Bytes(), want) {
		t.Fatalf("output corrupted by failed Resolve: got %q, want %q", out.String(), string(want))
	}
	if strings.Contains(out.String(), "CORRUPT-PARTIAL") {
		t.Fatalf("partial Resolve bytes leaked into output: %q", out.String())
	}
}

func TestControlPlaneBundlesCacheBypassesOnHead405OrMissingDigest(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		headStatus int
		withDigest bool
	}{
		{name: "head 405 method not allowed", headStatus: http.StatusMethodNotAllowed, withDigest: false},
		{name: "head 200 without X-Content-SHA256", headStatus: http.StatusOK, withDigest: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := []byte("direct-stream-payload")
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					if tc.withDigest {
						w.Header().Set(cp.HeaderContentSHA256, sha256HexBytes(want))
					}
					w.WriteHeader(tc.headStatus)
					return
				}
				_, _ = w.Write(want)
			}))
			defer srv.Close()

			l1, err := machine.NewLocalFSCache(filepath.Join(t.TempDir(), "cas"))
			if err != nil {
				t.Fatal(err)
			}
			bundles := &ControlPlaneBundles{
				Client: &cp.BundleClient{
					BaseURL:     srv.URL,
					HTTP:        srv.Client(),
					BearerToken: secret.New("worker-tok"),
				},
				Cache: &fabric.TieredCache{L1: l1},
			}
			var out bytes.Buffer
			if err := bundles.FetchBundle(context.Background(), WorkstreamKey{WorkstreamID: "ws-bypass"}, "ws-bypass/snapshots/s1.bundle", &out); err != nil {
				t.Fatalf("FetchBundle (%s): %v", tc.name, err)
			}
			if !bytes.Equal(out.Bytes(), want) {
				t.Fatalf("got %q, want %q", out.String(), string(want))
			}
		})
	}
}
