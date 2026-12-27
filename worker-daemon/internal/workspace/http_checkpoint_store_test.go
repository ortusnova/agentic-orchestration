package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
)

func TestHTTPCheckpointStore_CrossWorkerPutAndGet(t *testing.T) {
	t.Parallel()

	var (
		mu      sync.Mutex
		objects = map[string][]byte{}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer ckpt-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if !strings.HasPrefix(r.URL.Path, cp.CheckpointsPrefix) {
			http.NotFound(w, r)
			return
		}
		key := strings.TrimPrefix(r.URL.Path, cp.CheckpointsPrefix)
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			sum := sha256.Sum256(body)
			digest := hex.EncodeToString(sum[:])
			if r.Header.Get(cp.HeaderContentSHA256) != digest {
				http.Error(w, "bad sha256", http.StatusUnprocessableEntity)
				return
			}
			mu.Lock()
			objects[key] = body
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(cp.HeaderContentSHA256, digest)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(cp.BundleObjectMeta{
				Namespace: cp.BundleNamespaceCheckpoints,
				Key:       key,
				Size:      int64(len(body)),
				SHA256:    digest,
			})
		case http.MethodGet:
			mu.Lock()
			data, ok := objects[key]
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			sum := sha256.Sum256(data)
			w.Header().Set(cp.HeaderContentSHA256, hex.EncodeToString(sum[:]))
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	// Worker A uploads a checkpoint; Worker B downloads the exact bytes.
	workerA := &HTTPCheckpointStore{
		Client: &cp.BundleClient{BaseURL: srv.URL, HTTP: srv.Client(), BearerToken: secret.New("ckpt-token"), WorkerID: "worker-a"},
	}
	workerB := &HTTPCheckpointStore{
		Client: &cp.BundleClient{BaseURL: srv.URL, HTTP: srv.Client(), BearerToken: secret.New("ckpt-token"), WorkerID: "worker-b"},
	}

	want := []byte("checkpoint-tarball-bytes")
	ref, err := workerA.Put(context.Background(), "sess-42", want)
	if err != nil {
		t.Fatalf("workerA.Put: %v", err)
	}
	got, err := workerB.Get(context.Background(), ref)
	if err != nil {
		t.Fatalf("workerB.Get: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("cross-worker checkpoint mismatch: got %q, want %q", got, want)
	}

	if _, err := workerB.Get(context.Background(), "missing-ref"); !errors.Is(err, ErrCheckpointNotFound) {
		t.Fatalf("missing checkpoint want ErrCheckpointNotFound, got %v", err)
	}
	if _, err := workerB.Get(context.Background(), "../escape"); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("traversal ref want ErrPathTraversal, got %v", err)
	}
}
