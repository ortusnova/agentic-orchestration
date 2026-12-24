package fabric

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"sync"
	"testing"
)

type fakeRuntime struct {
	kind SandboxBackendKind
	caps RuntimeCapabilities
}

func (f fakeRuntime) Kind() SandboxBackendKind          { return f.kind }
func (f fakeRuntime) Capabilities() RuntimeCapabilities { return f.caps }
func (f fakeRuntime) Healthy(context.Context) error     { return nil }
func (f fakeRuntime) Provision(context.Context, SandboxCreateSpec) (SandboxHandle, error) {
	return nil, nil
}

type memCacheStore struct {
	name    string
	mu      sync.Mutex
	entries map[string][]byte
	corrupt bool
}

func newMemCacheStore(name string) *memCacheStore {
	return &memCacheStore{name: name, entries: make(map[string][]byte)}
}

func (m *memCacheStore) Name() string { return m.name }

func (m *memCacheStore) Get(_ context.Context, key CacheKey, dst io.Writer) (CacheEntry, error) {
	m.mu.Lock()
	raw, ok := m.entries[key.String()]
	corrupt := m.corrupt
	m.mu.Unlock()
	if !ok {
		return CacheEntry{}, ErrCacheMiss
	}
	sum := sha256.Sum256(raw)
	payload := raw
	if corrupt {
		payload = append([]byte("tampered-"), raw...)
	}
	n, err := dst.Write(payload)
	if err != nil {
		return CacheEntry{}, err
	}
	return CacheEntry{Key: key, SHA256: hex.EncodeToString(sum[:]), Size: int64(n)}, nil
}

func (m *memCacheStore) Put(_ context.Context, key CacheKey, src io.Reader) (CacheEntry, error) {
	raw, err := io.ReadAll(src)
	if err != nil {
		return CacheEntry{}, err
	}
	sum := sha256.Sum256(raw)
	m.mu.Lock()
	m.entries[key.String()] = raw
	m.mu.Unlock()
	return CacheEntry{Key: key, SHA256: hex.EncodeToString(sum[:]), Size: int64(len(raw))}, nil
}

func TestComputeJobSpecValidate(t *testing.T) {
	valid := ComputeJobSpec{
		WorkstreamID: "ws-1",
		PackOrImage:  "go-base",
		Command:      []string{"go", "test", "./..."},
		Backend:      BackendSmolVM,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid spec, got %v", err)
	}
	for _, bad := range []ComputeJobSpec{
		{PackOrImage: "go", Command: []string{"true"}},
		{WorkstreamID: "ws-1", Command: []string{"true"}},
		{WorkstreamID: "ws-1", PackOrImage: "go"},
		{WorkstreamID: "ws-1", PackOrImage: "go", Command: []string{"true"}, Backend: "bad/kind"},
		{WorkstreamID: "ws-1", PackOrImage: "go", Command: []string{"true"}, Resources: ComputeResources{MemoryMiB: -1}},
	} {
		if err := bad.Validate(); err == nil {
			t.Fatalf("expected error for invalid spec %+v", bad)
		}
	}
}

func TestRuntimeRegistryResolveFailClosed(t *testing.T) {
	reg := NewRuntimeRegistry()
	if err := reg.Register(fakeRuntime{kind: BackendK8sSandbox, caps: RuntimeCapabilities{Kind: BackendK8sSandbox, NestedKVM: false}}); err != nil {
		t.Fatalf("register k8s-sandbox: %v", err)
	}
	if err := reg.Register(fakeRuntime{kind: BackendSmolVM, caps: RuntimeCapabilities{Kind: BackendSmolVM, NestedKVM: true}}); err != nil {
		t.Fatalf("register smolvm: %v", err)
	}

	rt, err := reg.Resolve("", true)
	if err != nil || rt.Kind() != BackendSmolVM {
		t.Fatalf("Resolve(nested=true) = (%v, %v), want smolvm", rt, err)
	}
	if _, err := reg.Resolve(BackendK8sSandbox, true); err == nil {
		t.Fatal("expected Resolve(k8s-sandbox, nested=true) to fail closed")
	}
	if _, err := reg.Resolve("nonexistent", false); !errors.Is(err, ErrUnknownSandboxRuntime) {
		t.Fatalf("expected ErrUnknownSandboxRuntime, got %v", err)
	}
}

func TestTieredCacheL1L2PromotionAndTamperRejection(t *testing.T) {
	ctx := context.Background()
	l1 := newMemCacheStore("local-reflink")
	l2 := newMemCacheStore("s3-cas")
	tc := &TieredCache{L1: l1, L2: l2}

	data := []byte("reproducible-pack-bytes-v1")
	sum := sha256.Sum256(data)
	key := CacheKey{Namespace: "packs", Name: "go-1.27", Digest: hex.EncodeToString(sum[:])}

	// Seed only L2.
	if _, err := l2.Put(ctx, key, bytes.NewReader(data)); err != nil {
		t.Fatalf("seed L2: %v", err)
	}

	// First resolve hits L2 and promotes to L1.
	var buf bytes.Buffer
	entry, err := tc.Resolve(ctx, key, &buf)
	if err != nil {
		t.Fatalf("Resolve L2 hit: %v", err)
	}
	if entry.Tier != "L2:s3-cas" || !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("unexpected L2 entry=%+v data=%q", entry, buf.String())
	}

	// Second resolve hits promoted L1.
	buf.Reset()
	entry, err = tc.Resolve(ctx, key, &buf)
	if err != nil {
		t.Fatalf("Resolve promoted L1 hit: %v", err)
	}
	if entry.Tier != "L1:local-reflink" {
		t.Fatalf("expected L1 hit after promotion, got %q", entry.Tier)
	}

	// Tampered artifact fails closed with ErrDigestMismatch.
	l1.corrupt = true
	buf.Reset()
	if _, err := tc.Resolve(ctx, key, &buf); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("expected ErrDigestMismatch on tampered L1 bytes, got %v", err)
	}
}
