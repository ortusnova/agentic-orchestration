package machine_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

type conformanceMachine struct {
	spec    machine.Spec
	stopped bool
	deleted bool
}

func (m *conformanceMachine) Name() string            { return m.spec.Name }
func (m *conformanceMachine) GuestAddr(string) string { return "127.0.0.1" }
func (m *conformanceMachine) Exec(_ context.Context, _ machine.Exec) (int, error) {
	return 0, nil
}
func (m *conformanceMachine) Stop(context.Context) error   { m.stopped = true; return nil }
func (m *conformanceMachine) Delete(context.Context) error { m.deleted = true; return nil }

type conformanceBackend struct {
	name    string
	mu      sync.Mutex
	created []machine.Spec
}

func (b *conformanceBackend) Name() string                    { return b.name }
func (b *conformanceBackend) Available(context.Context) error { return nil }
func (b *conformanceBackend) Create(_ context.Context, spec machine.Spec) (machine.Machine, error) {
	b.mu.Lock()
	b.created = append(b.created, spec)
	b.mu.Unlock()
	return &conformanceMachine{spec: spec}, nil
}

func TestBackendRuntimeAdapterConformanceSmolvmAndK8sSandbox(t *testing.T) {
	t.Parallel()

	smolBackend := &conformanceBackend{name: "smolvm"}
	k8sBackend := &conformanceBackend{name: "k8s-sandbox"}

	reg, err := machine.NewDefaultRuntimeRegistry(smolBackend, k8sBackend, true)
	if err != nil {
		t.Fatalf("NewDefaultRuntimeRegistry: %v", err)
	}

	runtimes := []struct {
		kind     fabric.SandboxBackendKind
		backend  *conformanceBackend
		nestedOK bool
		netMode  string
	}{
		{kind: fabric.BackendSmolVM, backend: smolBackend, nestedOK: true, netMode: "virtio-net"},
		{kind: fabric.BackendK8sSandbox, backend: k8sBackend, nestedOK: false, netMode: "k8s-networkpolicy"},
	}

	for _, tc := range runtimes {
		t.Run(string(tc.kind), func(t *testing.T) {
			rt, err := reg.Get(tc.kind)
			if err != nil {
				t.Fatalf("Registry.Get(%s): %v", tc.kind, err)
			}
			if err := rt.Healthy(context.Background()); err != nil {
				t.Fatalf("Healthy: %v", err)
			}
			if rt.Capabilities().NetworkMode != tc.netMode {
				t.Fatalf("NetworkMode = %q, want %q", rt.Capabilities().NetworkMode, tc.netMode)
			}

			spec := fabric.SandboxCreateSpec{
				Name:        "sb-" + string(tc.kind),
				PackOrImage: "ghcr.io/example/agent:1",
				ShareDir:    "/tmp/share",
				User:        "builder",
				Nested:      tc.nestedOK,
				Resources:   fabric.ComputeResources{VCPUs: 4, MemoryMiB: 4096, DiskMiB: 20480},
				Labels:      map[string]string{"ao.tenant_id": "tenant-1"},
				HostEnv:     []string{"SMOLVM_LIB_DIR=/opt/kernel"},
				Network: &fabric.SandboxNetwork{
					Hosts:   []string{"api.example.com"},
					UDP:     []string{"10.0.0.1/32:53"},
					Private: []string{"10.0.0.0/24"},
				},
				Forwards: []fabric.SandboxForward{
					{Name: "egress", HostSocket: "/run/worker/egress.sock", GuestPort: 8080},
				},
				Mounts: []fabric.SandboxMount{
					{Host: "/cache/nix", Guest: "/nix-cache", ReadOnly: true},
				},
				RepoMounts: []fabric.SandboxRepoMount{
					{Name: "sibling", Repo: "org/sibling", RelPath: ".repos/sibling", HostPath: "/tmp/sibling", GuestPath: "/workspace/.repos/sibling", ReadOnly: true},
				},
				Cgroup: &fabric.SandboxCgroup{
					Slice:          "ortus-sandboxes.slice",
					CPUWeight:      20,
					IOWeight:       25,
					Nice:           10,
					OOMScoreAdjust: 500,
					MemoryHighPct:  85,
					MemTotalBytes:  32 << 30,
				},
			}

			handle, err := rt.Provision(context.Background(), spec)
			if err != nil {
				t.Fatalf("Provision: %v", err)
			}
			if handle.ID() != spec.Name || handle.Backend() != tc.kind {
				t.Fatalf("handle = (%q, %q), want (%q, %q)", handle.ID(), handle.Backend(), spec.Name, tc.kind)
			}
			if err := handle.Stop(context.Background()); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			if err := handle.Destroy(context.Background()); err != nil {
				t.Fatalf("Destroy: %v", err)
			}

			tc.backend.mu.Lock()
			if len(tc.backend.created) != 1 {
				tc.backend.mu.Unlock()
				t.Fatalf("expected 1 machine created, got %d", len(tc.backend.created))
			}
			got := tc.backend.created[0]
			tc.backend.mu.Unlock()

			if got.Network == nil || !slices.Equal(got.Network.Hosts, spec.Network.Hosts) || !slices.Equal(got.Network.UDP, spec.Network.UDP) || !slices.Equal(got.Network.Private, spec.Network.Private) {
				t.Fatalf("Network not preserved: got=%+v want=%+v", got.Network, spec.Network)
			}
			if len(got.Forwards) != 1 || got.Forwards[0].HostSocket != "/run/worker/egress.sock" || got.Forwards[0].GuestPort != 8080 {
				t.Fatalf("Forwards not preserved: %+v", got.Forwards)
			}
			if len(got.Mounts) != 1 || got.Mounts[0].Host != "/cache/nix" || !got.Mounts[0].ReadOnly {
				t.Fatalf("Mounts not preserved: %+v", got.Mounts)
			}
			if len(got.RepoMounts) != 1 || got.RepoMounts[0].GuestPath != "/workspace/.repos/sibling" || got.RepoMounts[0].HostPath != "/tmp/sibling" || !got.RepoMounts[0].ReadOnly {
				t.Fatalf("RepoMounts not preserved: %+v", got.RepoMounts)
			}
			if got.Cgroup == nil || got.Cgroup.Slice != "ortus-sandboxes.slice" || got.Cgroup.CPUWeight != 20 || got.Cgroup.MemoryHighPct != 85 {
				t.Fatalf("Cgroup not preserved: %+v", got.Cgroup)
			}
			if !slices.Equal(got.HostEnv, spec.HostEnv) {
				t.Fatalf("HostEnv not preserved: %+v", got.HostEnv)
			}

			// k8s-sandbox must reject nested=true fail-closed, and must allow empty
			// PackOrImage because SandboxTemplate supplies the container image in cluster mode.
			if !tc.nestedOK {
				nestedSpec := spec
				nestedSpec.Name = "sb-nested-denied"
				nestedSpec.Nested = true
				if _, err := rt.Provision(context.Background(), nestedSpec); err == nil {
					t.Fatalf("%s runtime must reject nested=true fail-closed", tc.kind)
				}

				tmplSpec := spec
				tmplSpec.Name = "sb-template-image"
				tmplSpec.PackOrImage = ""
				tmplHandle, err := rt.Provision(context.Background(), tmplSpec)
				if err != nil {
					t.Fatalf("%s runtime must allow empty PackOrImage when SandboxTemplate supplies image: %v", tc.kind, err)
				}
				_ = tmplHandle.Destroy(context.Background())
			} else {
				// Non-template backends (smolvm) still require explicit PackOrImage fail-closed.
				noPackSpec := spec
				noPackSpec.Name = "sb-missing-pack"
				noPackSpec.PackOrImage = ""
				if _, err := rt.Provision(context.Background(), noPackSpec); err == nil {
					t.Fatalf("%s runtime must still reject empty PackOrImage fail-closed", tc.kind)
				}
			}
		})
	}
}

func TestLocalFSCacheReflinkAndBoundedLRUEviction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	// Limit cache to 25 bytes; each entry is 10 bytes, so max 2 entries fit.
	cache, err := machine.NewLocalFSCacheWithLimit(filepath.Join(t.TempDir(), "cas"), 25)
	if err != nil {
		t.Fatalf("NewLocalFSCacheWithLimit: %v", err)
	}
	if cache.MaxBytes() != 25 {
		t.Fatalf("MaxBytes = %d, want 25", cache.MaxBytes())
	}

	makeKey := func(name string, data []byte) fabric.CacheKey {
		sum := sha256.Sum256(data)
		return fabric.CacheKey{
			Namespace: "packs",
			Name:      name,
			Digest:    hex.EncodeToString(sum[:]),
		}
	}

	dataA := []byte("0123456789") // 10 bytes
	dataB := []byte("abcdefghij") // 10 bytes
	dataC := []byte("ABCDEFGHIJ") // 10 bytes

	keyA := makeKey("a", dataA)
	keyB := makeKey("b", dataB)
	keyC := makeKey("c", dataC)

	// Put via *os.File to exercise the Linux FICLONE reflink (or io.Copy fallback) path.
	srcPath := filepath.Join(t.TempDir(), "src-a.bin")
	if err := os.WriteFile(srcPath, dataA, 0o600); err != nil {
		t.Fatal(err)
	}
	srcFile, err := os.Open(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	entryA, err := cache.Put(ctx, keyA, srcFile)
	_ = srcFile.Close()
	if err != nil {
		t.Fatalf("Put(A via file): %v", err)
	}
	if entryA.SHA256 != keyA.Digest || entryA.Size != 10 {
		t.Fatalf("unexpected entryA: %+v", entryA)
	}

	if _, err := cache.Put(ctx, keyB, bytes.NewReader(dataB)); err != nil {
		t.Fatalf("Put(B): %v", err)
	}

	// Touch A via Get into an *os.File so B becomes least-recently-used.
	dstFile, err := os.Create(filepath.Join(t.TempDir(), "dst-a.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Get(ctx, keyA, dstFile); err != nil {
		_ = dstFile.Close()
		t.Fatalf("Get(A via file): %v", err)
	}
	_ = dstFile.Close()

	// Put C -> total would be 30 > 25, so LRU entry B must be evicted while A and C remain.
	if _, err := cache.Put(ctx, keyC, bytes.NewReader(dataC)); err != nil {
		t.Fatalf("Put(C): %v", err)
	}

	var buf bytes.Buffer
	if _, err := cache.Get(ctx, keyB, &buf); !errors.Is(err, fabric.ErrCacheMiss) {
		t.Fatalf("expected LRU entry B to be evicted (ErrCacheMiss), got %v", err)
	}
	buf.Reset()
	if _, err := cache.Get(ctx, keyA, &buf); err != nil || !bytes.Equal(buf.Bytes(), dataA) {
		t.Fatalf("expected recently used entry A retained, err=%v data=%q", err, buf.String())
	}
	buf.Reset()
	if _, err := cache.Get(ctx, keyC, &buf); err != nil || !bytes.Equal(buf.Bytes(), dataC) {
		t.Fatalf("expected newest entry C retained, err=%v data=%q", err, buf.String())
	}

	// TieredCache.Resolve into *os.File preserves FileCacheStore.GetToFile zero-copy path.
	tc := &fabric.TieredCache{L1: cache}
	resolvedPath := filepath.Join(t.TempDir(), "tiered-a.bin")
	resolvedFile, err := os.Create(resolvedPath)
	if err != nil {
		t.Fatal(err)
	}
	entryTiered, err := tc.Resolve(ctx, keyA, resolvedFile)
	_ = resolvedFile.Close()
	if err != nil {
		t.Fatalf("TieredCache.Resolve into *os.File: %v", err)
	}
	if entryTiered.SHA256 != keyA.Digest || entryTiered.Tier != "L1:"+cache.Name() {
		t.Fatalf("unexpected tiered entry: %+v", entryTiered)
	}
	gotTiered, err := os.ReadFile(resolvedPath)
	if err != nil || !bytes.Equal(gotTiered, dataA) {
		t.Fatalf("tiered resolved file = %q (err=%v), want %q", gotTiered, err, dataA)
	}

	// Corrupt cached file on disk -> Get into *os.File MUST return ErrDigestMismatch and leave dstFile truncated!
	corruptCacheDir := filepath.Join(t.TempDir(), "corrupt-cas")
	corruptCache, err := machine.NewLocalFSCache(corruptCacheDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := corruptCache.Put(ctx, keyA, bytes.NewReader(dataA)); err != nil {
		t.Fatal(err)
	}
	blobPath := filepath.Join(corruptCacheDir, keyA.Namespace, keyA.Name, keyA.Digest+".blob")
	if err := os.WriteFile(blobPath, []byte("CORRUPTED!"), 0o600); err != nil {
		t.Fatal(err)
	}
	badDstPath := filepath.Join(t.TempDir(), "bad-dst.bin")
	badDst, err := os.Create(badDstPath)
	if err != nil {
		t.Fatal(err)
	}
	_, getErr := corruptCache.Get(ctx, keyA, badDst)
	_ = badDst.Close()
	if !errors.Is(getErr, fabric.ErrDigestMismatch) {
		t.Fatalf("expected ErrDigestMismatch on corrupted blob, got %v", getErr)
	}
	info, statErr := os.Stat(badDstPath)
	if statErr != nil {
		t.Fatal(statErr)
	}
	if info.Size() != 0 {
		t.Fatalf("expected corrupted dstFile truncated to 0 bytes, got %d bytes", info.Size())
	}
}
