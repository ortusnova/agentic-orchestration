package cp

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
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeBundleServer struct {
	*httptest.Server
	mu         sync.Mutex
	token      string
	objects    map[string][]byte
	corruptGet bool
}

func newFakeBundleServer(t *testing.T, token string) *fakeBundleServer {
	t.Helper()
	f := &fakeBundleServer{
		token:   token,
		objects: map[string][]byte{},
	}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+f.token {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		var ns BundleNamespace
		var key string
		switch {
		case strings.HasPrefix(r.URL.Path, BundlesPrefix):
			ns = BundleNamespaceBundles
			key = strings.TrimPrefix(r.URL.Path, BundlesPrefix)
		case strings.HasPrefix(r.URL.Path, CheckpointsPrefix):
			ns = BundleNamespaceCheckpoints
			key = strings.TrimPrefix(r.URL.Path, CheckpointsPrefix)
		default:
			http.NotFound(w, r)
			return
		}
		fullKey := string(ns) + "/" + key
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			sum := sha256.Sum256(body)
			digest := hex.EncodeToString(sum[:])
			if want := r.Header.Get(HeaderContentSHA256); want != "" && want != digest {
				http.Error(w, `{"error":"integrity_mismatch"}`, http.StatusUnprocessableEntity)
				return
			}
			f.mu.Lock()
			f.objects[fullKey] = body
			f.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(HeaderContentSHA256, digest)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(BundleObjectMeta{
				Namespace:   ns,
				Key:         key,
				Size:        int64(len(body)),
				SHA256:      digest,
				ContentType: r.Header.Get("Content-Type"),
				UpdatedAt:   time.Now().UTC(),
			})
		case http.MethodGet, http.MethodHead:
			f.mu.Lock()
			data, ok := f.objects[fullKey]
			corrupt := f.corruptGet
			f.mu.Unlock()
			if !ok {
				http.Error(w, `{"error":"not_found"}`, http.StatusNotFound)
				return
			}
			sum := sha256.Sum256(data)
			digest := hex.EncodeToString(sum[:])
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set(HeaderContentSHA256, digest)
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				if corrupt && len(data) > 0 {
					bad := append([]byte(nil), data...)
					bad[0] ^= 0xff
					_, _ = w.Write(bad)
					return
				}
				_, _ = w.Write(data)
			}
		case http.MethodDelete:
			f.mu.Lock()
			_, ok := f.objects[fullKey]
			delete(f.objects, fullKey)
			f.mu.Unlock()
			if !ok {
				http.Error(w, `{"error":"not_found"}`, http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func TestBundleClient_PutGetHeadDeleteAndIntegrity(t *testing.T) {
	t.Parallel()

	srv := newFakeBundleServer(t, "bundle-tok-1234")
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("bundle-tok-1234\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	client := &BundleClient{
		BaseURL:        srv.URL,
		HTTP:           srv.Client(),
		TokenFile:      tokFile,
		IdentityHeader: "X-Worker-ID",
		WorkerID:       "worker-a",
	}

	payload := []byte("git bundle payload bytes")
	ctx := context.Background()
	meta, err := client.Put(ctx, BundleNamespaceBundles, "ws-1/seed.bundle", payload, "")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if meta.Namespace != BundleNamespaceBundles || meta.Key != "ws-1/seed.bundle" || meta.Size != int64(len(payload)) || meta.SHA256 == "" {
		t.Fatalf("unexpected Put meta: %+v", meta)
	}

	headMeta, err := client.Head(ctx, BundleNamespaceBundles, "ws-1/seed.bundle")
	if err != nil {
		t.Fatalf("Head: %v", err)
	}
	if headMeta.SHA256 != meta.SHA256 || headMeta.Size != meta.Size {
		t.Fatalf("Head meta = %+v, want sha256=%s size=%d", headMeta, meta.SHA256, meta.Size)
	}

	got, getMeta, err := client.GetBytes(ctx, BundleNamespaceBundles, "ws-1/seed.bundle", 0)
	if err != nil {
		t.Fatalf("GetBytes: %v", err)
	}
	if !bytes.Equal(got, payload) || getMeta.SHA256 != meta.SHA256 {
		t.Fatalf("GetBytes mismatch: got=%q meta=%+v", got, getMeta)
	}

	// Transit corruption fails closed with ErrBundleIntegrity.
	srv.mu.Lock()
	srv.corruptGet = true
	srv.mu.Unlock()
	if _, _, err := client.GetBytes(ctx, BundleNamespaceBundles, "ws-1/seed.bundle", 0); !errors.Is(err, ErrBundleIntegrity) {
		t.Fatalf("corrupted download want ErrBundleIntegrity, got %v", err)
	}
	srv.mu.Lock()
	srv.corruptGet = false
	srv.mu.Unlock()

	if err := client.Delete(ctx, BundleNamespaceBundles, "ws-1/seed.bundle"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := client.Head(ctx, BundleNamespaceBundles, "ws-1/seed.bundle"); !errors.Is(err, ErrBundleNotFound) {
		t.Fatalf("Head after Delete want ErrBundleNotFound, got %v", err)
	}

	// Path traversal and missing auth fail closed.
	for _, bad := range []string{"", "../etc/passwd", "a//b", "a/b/c/d/e/f/g", "/abs", "a%2fb"} {
		if _, err := client.Put(ctx, BundleNamespaceCheckpoints, bad, payload, ""); !errors.Is(err, ErrBundleInvalidKey) {
			t.Fatalf("Put(%q) want ErrBundleInvalidKey, got %v", bad, err)
		}
	}
	noAuth := &BundleClient{BaseURL: srv.URL, HTTP: srv.Client()}
	if _, err := noAuth.Put(ctx, BundleNamespaceCheckpoints, "ckpt-1", payload, ""); !errors.Is(err, ErrBundleAuthRequired) {
		t.Fatalf("Put without auth want ErrBundleAuthRequired, got %v", err)
	}
}
