package machine_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestLocalFSCachePutGetLayoutAndAtomicWrite(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "cas-root")
	cache, err := machine.NewLocalFSCache(root)
	if err != nil {
		t.Fatalf("NewLocalFSCache() = %v", err)
	}

	payload := []byte("deterministic-pack-layer-v1")
	digest := sha256Hex(payload)
	key := fabric.CacheKey{Namespace: "packs", Name: "go-1.26", Digest: digest}

	// Miss before root directory exists.
	var out bytes.Buffer
	if _, err := cache.Get(ctx, key, &out); !errors.Is(err, fabric.ErrCacheMiss) {
		t.Fatalf("Get(missing) = %v, want ErrCacheMiss", err)
	}

	// Put writes atomically to <root>/<namespace>/<name>/<digest>.blob.
	entry, err := cache.Put(ctx, key, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() = %v", err)
	}
	if entry.SHA256 != digest || entry.Size != int64(len(payload)) {
		t.Fatalf("unexpected Put entry: %+v", entry)
	}
	expectedPath := filepath.Join(root, "packs", "go-1.26", digest+".blob")
	if _, err := os.Stat(expectedPath); err != nil {
		t.Fatalf("expected blob at %s: %v", expectedPath, err)
	}
	entries, err := os.ReadDir(filepath.Dir(expectedPath))
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != digest+".blob" {
		t.Fatalf("unexpected files in digest dir (temp file leaked?): %v", entries)
	}

	// Get returns verified bytes.
	out.Reset()
	got, err := cache.Get(ctx, key, &out)
	if err != nil {
		t.Fatalf("Get() = %v", err)
	}
	if got.SHA256 != digest || !bytes.Equal(out.Bytes(), payload) {
		t.Fatalf("Get mismatch: entry=%+v body=%q", got, out.String())
	}

	// Empty digest stores under <root>/<namespace>/<name>.blob.
	mutableKey := fabric.CacheKey{Namespace: "packs", Name: "go-1.26"}
	mutPayload := []byte("mutable-latest-tag")
	mutEntry, err := cache.Put(ctx, mutableKey, bytes.NewReader(mutPayload))
	if err != nil {
		t.Fatalf("Put(empty digest) = %v", err)
	}
	if mutEntry.SHA256 != sha256Hex(mutPayload) {
		t.Fatalf("mutable SHA256 = %q, want %q", mutEntry.SHA256, sha256Hex(mutPayload))
	}
	mutPath := filepath.Join(root, "packs", "go-1.26.blob")
	if _, err := os.Stat(mutPath); err != nil {
		t.Fatalf("expected mutable blob at %s: %v", mutPath, err)
	}

	// Put rejects mismatched digest fail-closed without publishing blob or leaking temp files.
	badKey := fabric.CacheKey{Namespace: "packs", Name: "bad-put", Digest: strings.Repeat("a", 64)}
	if _, err := cache.Put(ctx, badKey, bytes.NewReader([]byte("wrong-bytes"))); !errors.Is(err, fabric.ErrDigestMismatch) {
		t.Fatalf("Put(wrong digest) = %v, want ErrDigestMismatch", err)
	}
	if _, err := os.Stat(filepath.Join(root, "packs", "bad-put", badKey.Digest+".blob")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupt Put must not publish target blob, stat err = %v", err)
	}

	// Corrupted blob on disk fails closed with ErrDigestMismatch.
	if err := os.WriteFile(expectedPath, []byte("corrupted-on-disk"), 0o600); err != nil {
		t.Fatalf("corrupt file: %v", err)
	}
	out.Reset()
	if _, err := cache.Get(ctx, key, &out); !errors.Is(err, fabric.ErrDigestMismatch) {
		t.Fatalf("Get(corrupted) = %v, want ErrDigestMismatch", err)
	}
}

func TestLocalFSCachePathTraversalRejected(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cache, err := machine.NewLocalFSCache(root)
	if err != nil {
		t.Fatalf("NewLocalFSCache() = %v", err)
	}

	badKeys := []fabric.CacheKey{
		{Namespace: "", Name: "ok"},
		{Namespace: "ok", Name: ""},
		{Namespace: "..", Name: "ok"},
		{Namespace: "ok", Name: ".."},
		{Namespace: ".", Name: "ok"},
		{Namespace: "ok", Name: "."},
		{Namespace: "../escape", Name: "ok"},
		{Namespace: "ok", Name: "../escape"},
		{Namespace: "a/b", Name: "ok"},
		{Namespace: "ok", Name: `a\b`},
		{Namespace: " ok", Name: "ok"},
		{Namespace: "ok", Name: "ok "},
		{Namespace: "ok", Name: "bad\x00name"},
		{Namespace: "ok", Name: "ok", Digest: "not-a-sha256"},
		{Namespace: "ok", Name: "ok", Digest: strings.Repeat("z", 64)},
	}
	for _, key := range badKeys {
		var buf bytes.Buffer
		if _, err := cache.Get(ctx, key, &buf); err == nil {
			t.Fatalf("Get(%+v) succeeded, want error", key)
		}
		if _, err := cache.Put(ctx, key, bytes.NewReader([]byte("x"))); err == nil {
			t.Fatalf("Put(%+v) succeeded, want error", key)
		}
	}

	// Symlink escape inside cache root is blocked fail-closed by os.Root.
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("host-secret"), 0o600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(root, "packs"), 0o750); err != nil {
		t.Fatalf("mkdir packs: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "packs", "escape.blob")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	var out bytes.Buffer
	if _, err := cache.Get(ctx, fabric.CacheKey{Namespace: "packs", Name: "escape"}, &out); err == nil {
		t.Fatal("expected symlink escaping cache root to be rejected fail-closed")
	}
}

type casHTTPServer struct {
	mu       sync.Mutex
	blobs    map[string][]byte
	token    string
	tamper   map[string][]byte
	chunked  bool
	getCount atomic.Int64
	putCount atomic.Int64
}

func newCASHTTPServer(token string) *casHTTPServer {
	return &casHTTPServer{
		blobs:  make(map[string][]byte),
		token:  token,
		tamper: make(map[string][]byte),
	}
}

func (s *casHTTPServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.token != "" && r.Header.Get("Authorization") != "Bearer "+s.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.getCount.Add(1)
		s.mu.Lock()
		body, ok := s.blobs[r.URL.Path]
		tampered, hasTamper := s.tamper[r.URL.Path]
		chunked := s.chunked
		s.mu.Unlock()
		if !ok && !hasTamper {
			http.NotFound(w, r)
			return
		}
		if hasTamper {
			body = tampered
		}
		if chunked {
			// Force chunked transfer encoding by flushing headers without Content-Length.
			w.WriteHeader(http.StatusOK)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		}
		_, _ = w.Write(body)
	case http.MethodPut:
		s.putCount.Add(1)
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.blobs[r.URL.Path] = data
		s.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func TestHTTPCachePutGetAuthBoundsAndVerification(t *testing.T) {
	ctx := context.Background()
	srvBackend := newCASHTTPServer("secret-cas-token")
	ts := httptest.NewServer(srvBackend)
	defer ts.Close()

	// Invalid configs fail closed.
	for _, bad := range []machine.HTTPCacheConfig{
		{},
		{BaseURL: "ftp://example.com/cas"},
		{BaseURL: "http:///missing-host"},
		{BaseURL: ts.URL, MaxBytes: -1},
	} {
		if _, err := machine.NewHTTPCache(bad); err == nil {
			t.Fatalf("NewHTTPCache(%+v) succeeded, want error", bad)
		}
	}

	hc, err := machine.NewHTTPCache(machine.HTTPCacheConfig{
		BaseURL:     ts.URL + "/cas",
		BearerToken: secret.New("secret-cas-token"),
		MaxBytes:    64,
	})
	if err != nil {
		t.Fatalf("NewHTTPCache() = %v", err)
	}

	payload := []byte("http-cas-artifact-bytes")
	digest := sha256Hex(payload)
	key := fabric.CacheKey{Namespace: "baselines", Name: "repo-a", Digest: digest}

	// 404 maps to ErrCacheMiss.
	var buf bytes.Buffer
	if _, err := hc.Get(ctx, key, &buf); !errors.Is(err, fabric.ErrCacheMiss) {
		t.Fatalf("Get(404) = %v, want ErrCacheMiss", err)
	}

	// PUT uploads to <baseURL>/<namespace>/<name>/<digest> with auth.
	putEntry, err := hc.Put(ctx, key, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() = %v", err)
	}
	if putEntry.SHA256 != digest || putEntry.Size != int64(len(payload)) {
		t.Fatalf("unexpected Put entry: %+v", putEntry)
	}

	// GET downloads and verifies SHA-256.
	buf.Reset()
	getEntry, err := hc.Get(ctx, key, &buf)
	if err != nil {
		t.Fatalf("Get() = %v", err)
	}
	if getEntry.SHA256 != digest || !bytes.Equal(buf.Bytes(), payload) {
		t.Fatalf("Get mismatch: entry=%+v data=%q", getEntry, buf.String())
	}

	// Wrong bearer token fails closed (non-miss).
	badAuth, err := machine.NewHTTPCache(machine.HTTPCacheConfig{
		BaseURL:     ts.URL + "/cas",
		BearerToken: secret.New("wrong-token"),
	})
	if err != nil {
		t.Fatalf("NewHTTPCache(badAuth) = %v", err)
	}
	buf.Reset()
	if _, err := badAuth.Get(ctx, key, &buf); err == nil || errors.Is(err, fabric.ErrCacheMiss) {
		t.Fatalf("Get(wrong auth) = %v, want non-miss auth error", err)
	}

	// Oversized response rejected (known Content-Length and chunked).
	big := bytes.Repeat([]byte("B"), 100)
	bigKey := fabric.CacheKey{Namespace: "baselines", Name: "big", Digest: sha256Hex(big)}
	if _, err := hc.Put(ctx, bigKey, bytes.NewReader(big)); err != nil {
		t.Fatalf("Put(big) = %v", err)
	}
	buf.Reset()
	if _, err := hc.Get(ctx, bigKey, &buf); err == nil {
		t.Fatal("expected Get(big with Content-Length) to fail MaxBytes check")
	}
	srvBackend.mu.Lock()
	srvBackend.chunked = true
	srvBackend.mu.Unlock()
	buf.Reset()
	if _, err := hc.Get(ctx, bigKey, &buf); err == nil {
		t.Fatal("expected Get(big chunked) to fail MaxBytes check")
	}
	if int64(buf.Len()) > 64 {
		t.Fatalf("bounded reader wrote %d bytes, exceeding limit 64", buf.Len())
	}

	// PUT with mismatched digest fails closed before sending any HTTP request.
	putsBefore := srvBackend.putCount.Load()
	mismatchKey := fabric.CacheKey{Namespace: "baselines", Name: "bad", Digest: strings.Repeat("f", 64)}
	if _, err := hc.Put(ctx, mismatchKey, bytes.NewReader([]byte("nope"))); !errors.Is(err, fabric.ErrDigestMismatch) {
		t.Fatalf("Put(mismatch) = %v, want ErrDigestMismatch", err)
	}
	if srvBackend.putCount.Load() != putsBefore {
		t.Fatal("expected mismatched Put to abort before HTTP request")
	}

	// Path traversal key rejected before making HTTP call.
	getsBefore := srvBackend.getCount.Load()
	buf.Reset()
	if _, err := hc.Get(ctx, fabric.CacheKey{Namespace: "../etc", Name: "passwd"}, &buf); err == nil {
		t.Fatal("expected path traversal key to be rejected")
	}
	if srvBackend.getCount.Load() != getsBefore {
		t.Fatal("expected traversal key to fail before HTTP request")
	}
}

func TestTieredCacheEndToEndWithLocalFSAndHTTP(t *testing.T) {
	ctx := context.Background()
	srvBackend := newCASHTTPServer("tier-token")
	ts := httptest.NewServer(srvBackend)
	defer ts.Close()

	l1Root := filepath.Join(t.TempDir(), "l1")
	l1, err := machine.NewLocalFSCache(l1Root)
	if err != nil {
		t.Fatalf("NewLocalFSCache() = %v", err)
	}
	l2, err := machine.NewHTTPCache(machine.HTTPCacheConfig{
		BaseURL:     ts.URL + "/cas",
		BearerToken: secret.New("tier-token"),
	})
	if err != nil {
		t.Fatalf("NewHTTPCache() = %v", err)
	}

	tc := &fabric.TieredCache{L1: l1, L2: l2}

	data := []byte("reproducible-sandbox-rootfs-layer-v2")
	digest := sha256Hex(data)
	key := fabric.CacheKey{Namespace: "packs", Name: "go-1.26", Digest: digest}

	// Seed only L2.
	if _, err := l2.Put(ctx, key, bytes.NewReader(data)); err != nil {
		t.Fatalf("seed L2: %v", err)
	}

	// 1. Resolve hits L2 and promotes verified bytes into L1.
	var buf bytes.Buffer
	entry, err := tc.Resolve(ctx, key, &buf)
	if err != nil {
		t.Fatalf("Resolve(L2 hit) = %v", err)
	}
	if entry.Tier != "L2:http-cas" || entry.SHA256 != digest || !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("unexpected L2 resolve: entry=%+v body=%q", entry, buf.String())
	}
	if srvBackend.getCount.Load() != 1 {
		t.Fatalf("L2 GET count = %d, want 1", srvBackend.getCount.Load())
	}

	// 2. Second Resolve hits promoted L1 with zero L2 HTTP calls.
	buf.Reset()
	entry, err = tc.Resolve(ctx, key, &buf)
	if err != nil {
		t.Fatalf("Resolve(L1 hit) = %v", err)
	}
	if entry.Tier != "L1:local-fs" || !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("unexpected L1 resolve: entry=%+v body=%q", entry, buf.String())
	}
	if srvBackend.getCount.Load() != 1 {
		t.Fatalf("expected zero additional L2 GET calls on L1 hit, got %d", srvBackend.getCount.Load())
	}

	// 3. 404 on L2 returns ErrCacheMiss so callers fall back to L3 cold build.
	missingKey := fabric.CacheKey{Namespace: "packs", Name: "missing", Digest: sha256Hex([]byte("absent"))}
	buf.Reset()
	if _, err := tc.Resolve(ctx, missingKey, &buf); !errors.Is(err, fabric.ErrCacheMiss) {
		t.Fatalf("Resolve(missing) = %v, want ErrCacheMiss", err)
	}

	// 4. Tampered HTTP response is rejected with ErrDigestMismatch and never promoted to L1.
	tamperKey := fabric.CacheKey{Namespace: "packs", Name: "tampered", Digest: sha256Hex([]byte("expected-clean"))}
	srvBackend.mu.Lock()
	srvBackend.tamper["/cas/packs/tampered/"+tamperKey.Digest] = []byte("evil-tampered-bytes")
	srvBackend.mu.Unlock()

	buf.Reset()
	if _, err := tc.Resolve(ctx, tamperKey, &buf); !errors.Is(err, fabric.ErrDigestMismatch) {
		t.Fatalf("Resolve(tampered L2) = %v, want ErrDigestMismatch", err)
	}
	buf.Reset()
	if _, err := l1.Get(ctx, tamperKey, &buf); !errors.Is(err, fabric.ErrCacheMiss) {
		t.Fatalf("tampered L2 artifact must not be promoted to L1, L1 Get = %v", err)
	}

	// 5. Publish populates both L1 and L2.
	pubData := []byte("published-artifact-bytes")
	pubKey := fabric.CacheKey{Namespace: "packs", Name: "published", Digest: sha256Hex(pubData)}
	if _, err := tc.Publish(ctx, pubKey, func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(pubData)), nil
	}); err != nil {
		t.Fatalf("Publish() = %v", err)
	}
	buf.Reset()
	if _, err := l1.Get(ctx, pubKey, &buf); err != nil || !bytes.Equal(buf.Bytes(), pubData) {
		t.Fatalf("L1 after Publish: err=%v data=%q", err, buf.String())
	}
	buf.Reset()
	if _, err := l2.Get(ctx, pubKey, &buf); err != nil || !bytes.Equal(buf.Bytes(), pubData) {
		t.Fatalf("L2 after Publish: err=%v data=%q", err, buf.String())
	}
}
