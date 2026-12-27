package bundles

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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func sha256Of(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestSanitizeKeyRejectsTraversalAndMalformed(t *testing.T) {
	valid := []string{
		"ws-1/seed.bundle",
		"ws-1/org/repo/seed.bundle",
		"sess-42/ckpt-0123456789ab",
		"single_file-1.0.tar",
	}
	for _, k := range valid {
		if got, err := SanitizeKey(k); err != nil || got != k {
			t.Fatalf("SanitizeKey(%q) = (%q, %v), want valid", k, got, err)
		}
	}

	invalid := []string{
		"",
		" ",
		"/leading/slash",
		"trailing/slash/",
		"double//slash",
		"../escape",
		"a/../b",
		"a/./b",
		".",
		"..",
		`back\slash`,
		"encoded/%2e%2e/x",
		"bad\x00null",
		"a/b/c/d/e/f/g", // > 6 segments
		strings.Repeat("a", 257),
	}
	for _, k := range invalid {
		if _, err := SanitizeKey(k); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("SanitizeKey(%q) err = %v, want ErrInvalidKey", k, err)
		}
	}
}

func TestLocalStorePutGetHeadDeleteAndIntegrity(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	root := filepath.Join(t.TempDir(), "store")
	st, err := NewLocalStore(LocalStoreConfig{
		RootDir:  root,
		MaxBytes: 64,
		Now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ctx := ContextWithTenant(t.Context(), "tenant-test")
	payload := []byte("# v2 git bundle\nfake-bundle-contents")
	digest := sha256Of(payload)

	// Upload exceeding MaxBytes fails closed with ErrTooLarge and leaves no object.
	if _, err := st.Put(ctx, NamespaceBundles, "ws-1/huge.bundle", bytes.NewReader(bytes.Repeat([]byte("x"), 65)), PutOptions{}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized Put err = %v, want ErrTooLarge", err)
	}
	if _, err := st.Head(ctx, NamespaceBundles, "ws-1/huge.bundle"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("oversized blob should not exist, err = %v", err)
	}

	// Wrong ExpectedSHA256 fails closed with ErrIntegrityMismatch.
	if _, err := st.Put(ctx, NamespaceBundles, "ws-1/bad.bundle", bytes.NewReader(payload), PutOptions{
		ExpectedSHA256: strings.Repeat("0", 64),
	}); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("mismatched sha Put err = %v, want ErrIntegrityMismatch", err)
	}

	// Valid atomic Put + Head + Get.
	meta, err := st.Put(ctx, NamespaceBundles, "ws-1/seed.bundle", bytes.NewReader(payload), PutOptions{
		ExpectedSHA256: digest,
	})
	if err != nil {
		t.Fatal(err)
	}
	if meta.Size != int64(len(payload)) || meta.SHA256 != digest || meta.Namespace != NamespaceBundles {
		t.Fatalf("unexpected meta: %+v", meta)
	}

	headMeta, err := st.Head(ctx, NamespaceBundles, "ws-1/seed.bundle")
	if err != nil || headMeta.SHA256 != digest {
		t.Fatalf("Head = (%+v, %v)", headMeta, err)
	}

	rc, getMeta, err := st.Get(ctx, NamespaceBundles, "ws-1/seed.bundle")
	if err != nil {
		t.Fatal(err)
	}
	gotBytes, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(gotBytes, payload) || getMeta.SHA256 != digest {
		t.Fatalf("Get = (%q, %+v, %v)", string(gotBytes), getMeta, err)
	}

	// On-disk corruption is detected fail-closed on Get.
	blobFile := filepath.Join(root, "tenants", "tenant-test", "bundles", "ws-1", "seed.bundle.blob")
	if err := os.WriteFile(blobFile, []byte("corrupted-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	corruptRC, _, err := st.Get(ctx, NamespaceBundles, "ws-1/seed.bundle")
	if err != nil {
		t.Fatal(err)
	}
	_, readErr := io.ReadAll(corruptRC)
	_ = corruptRC.Close()
	if !errors.Is(readErr, ErrIntegrityMismatch) {
		t.Fatalf("corrupted blob read err = %v, want ErrIntegrityMismatch", readErr)
	}

	// Delete removes blob & metadata cleanly.
	if err := st.Delete(ctx, NamespaceBundles, "ws-1/seed.bundle"); err != nil {
		t.Fatal(err)
	}
	if err := st.Delete(ctx, NamespaceBundles, "ws-1/seed.bundle"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second Delete err = %v, want ErrNotFound", err)
	}
}

func TestS3StoreSigV4PutGetHeadDelete(t *testing.T) {
	type storedObj struct {
		data   []byte
		sha256 string
		ct     string
	}
	var (
		mu      sync.Mutex
		objects = map[string]storedObj{}
	)

	fakeS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=AKIAFAKE/20260601/us-east-1/s3/aws4_request, SignedHeaders=") {
			http.Error(w, "bad sigv4 auth: "+auth, http.StatusForbidden)
			return
		}
		if r.Header.Get("X-Amz-Date") != "20260601T120000Z" {
			http.Error(w, "bad date", http.StatusForbidden)
			return
		}
		objKey := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			b, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if r.Header.Get("X-Amz-Content-Sha256") != sha256Of(b) {
				http.Error(w, "payload hash mismatch", http.StatusBadRequest)
				return
			}
			mu.Lock()
			objects[objKey] = storedObj{data: b, sha256: r.Header.Get("X-Amz-Meta-Sha256"), ct: r.Header.Get("Content-Type")}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodGet, http.MethodHead:
			mu.Lock()
			obj, ok := objects[objKey]
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", obj.ct)
			w.Header().Set("X-Amz-Meta-Sha256", obj.sha256)
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				_, _ = w.Write(obj.data)
			}
		case http.MethodDelete:
			mu.Lock()
			_, ok := objects[objKey]
			delete(objects, objKey)
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(fakeS3.Close)

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	store, err := NewS3Store(S3StoreConfig{
		Endpoint:        fakeS3.URL,
		Bucket:          "factory-artifacts",
		Prefix:          "env-prod",
		AccessKeyID:     secret.New("AKIAFAKE"),
		SecretAccessKey: secret.New("SECRETFAKE"),
		MaxBytes:        1024,
		HTTPClient:      fakeS3.Client(),
		Now:             func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Default S3Store (without test HTTPClient) blocks loopback and metadata SSRF targets.
	ssrfStore, err := NewS3Store(S3StoreConfig{
		Endpoint:        fakeS3.URL,
		Bucket:          "factory-artifacts",
		AccessKeyID:     secret.New("AKIAFAKE"),
		SecretAccessKey: secret.New("SECRETFAKE"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ssrfStore.Head(t.Context(), NamespaceCheckpoints, "sess-1/ckpt-a"); err == nil {
		t.Fatal("expected default S3Store to block loopback SSRF target")
	}
	metaStore, err := NewS3Store(S3StoreConfig{
		Endpoint:        "http://169.254.169.254",
		Bucket:          "latest",
		AccessKeyID:     secret.New("AKIAFAKE"),
		SecretAccessKey: secret.New("SECRETFAKE"),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := ContextWithTenant(t.Context(), "tenant-test")
	if _, err := metaStore.Head(ctx, NamespaceCheckpoints, "meta-data"); err == nil {
		t.Fatal("expected default S3Store to block cloud metadata SSRF target")
	}

	data := []byte("checkpoint-tarball-bytes")
	digest := sha256Of(data)
	meta, err := store.Put(ctx, NamespaceCheckpoints, "sess-1/ckpt-a", bytes.NewReader(data), PutOptions{
		ExpectedSHA256: digest,
	})
	if err != nil {
		t.Fatal(err)
	}
	if meta.SHA256 != digest || meta.Size != int64(len(data)) {
		t.Fatalf("S3 Put meta = %+v", meta)
	}

	headMeta, err := store.Head(ctx, NamespaceCheckpoints, "sess-1/ckpt-a")
	if err != nil || headMeta.SHA256 != digest {
		t.Fatalf("S3 Head = (%+v, %v)", headMeta, err)
	}

	rc, _, err := store.Get(ctx, NamespaceCheckpoints, "sess-1/ckpt-a")
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("S3 Get = (%q, %v)", string(got), err)
	}

	if err := store.Delete(ctx, NamespaceCheckpoints, "sess-1/ckpt-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Head(ctx, NamespaceCheckpoints, "sess-1/ckpt-a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("S3 Head after Delete = %v, want ErrNotFound", err)
	}
}

func TestHandlerRoutesAuthLimitsAndIntegrity(t *testing.T) {
	store, err := NewLocalStore(LocalStoreConfig{
		RootDir:  filepath.Join(t.TempDir(), "bundles"),
		MaxBytes: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if _, err := NewHandler(HandlerConfig{Store: store}); err == nil {
		t.Fatal("NewHandler without auth must fail closed")
	}

	h, err := NewHandler(HandlerConfig{
		Store:               store,
		AuthTokens:          []secret.Secret{secret.New("ctrl-tok")},
		StaticTokenTenantID: "tenant-test",
		MaxUploadBytes:      128,
		IntrospectGrant: func(_ context.Context, tok string) (GrantInfo, error) {
			if tok == "worker-attempt-tok" {
				return GrantInfo{Active: true, TenantID: "tenant-test", Job: "job-1"}, nil
			}
			return GrantInfo{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	// Unauthenticated request fails closed with 401.
	resp, err := http.Get(srv.URL + BundlesPrefix + "ws-1/seed.bundle")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET = %d, want 401", resp.StatusCode)
	}

	// Path traversal fails closed with 400.
	travReq, _ := http.NewRequest(http.MethodGet, srv.URL+BundlesPrefix+"ws-1/%2e%2e/secret", nil)
	travReq.Header.Set("Authorization", "Bearer ctrl-tok")
	travResp, err := http.DefaultClient.Do(travReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = travResp.Body.Close()
	if travResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("traversal GET = %d, want 400", travResp.StatusCode)
	}

	// Oversized PUT fails closed with 413.
	bigReq, _ := http.NewRequest(http.MethodPut, srv.URL+CheckpointsPrefix+"sess-1/big", bytes.NewReader(bytes.Repeat([]byte("a"), 200)))
	bigReq.Header.Set("Authorization", "Bearer ctrl-tok")
	bigResp, err := http.DefaultClient.Do(bigReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = bigResp.Body.Close()
	if bigResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized PUT = %d, want 413", bigResp.StatusCode)
	}

	// Bad SHA-256 header fails closed with 422.
	payload := []byte("cross-worker-checkpoint-payload")
	badSHAReq, _ := http.NewRequest(http.MethodPut, srv.URL+CheckpointsPrefix+"sess-1/ckpt-1", bytes.NewReader(payload))
	badSHAReq.Header.Set("Authorization", "Bearer worker-attempt-tok")
	badSHAReq.Header.Set(HeaderContentSHA256, strings.Repeat("f", 64))
	badSHAResp, err := http.DefaultClient.Do(badSHAReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = badSHAResp.Body.Close()
	if badSHAResp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("bad sha256 PUT = %d, want 422", badSHAResp.StatusCode)
	}

	// Valid PUT using introspected worker attempt token + GET + HEAD + DELETE.
	digest := sha256Of(payload)
	putReq, _ := http.NewRequest(http.MethodPut, srv.URL+CheckpointsPrefix+"sess-1/ckpt-1", bytes.NewReader(payload))
	putReq.Header.Set("Authorization", "Bearer worker-attempt-tok")
	putReq.Header.Set(HeaderContentSHA256, digest)
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	var meta ObjectMeta
	if err := json.NewDecoder(putResp.Body).Decode(&meta); err != nil {
		t.Fatal(err)
	}
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusCreated || meta.SHA256 != digest {
		t.Fatalf("PUT = (%d, %+v)", putResp.StatusCode, meta)
	}

	headReq, _ := http.NewRequest(http.MethodHead, srv.URL+CheckpointsPrefix+"sess-1/ckpt-1", nil)
	headReq.Header.Set("Authorization", "Bearer worker-attempt-tok")
	headResp, err := http.DefaultClient.Do(headReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK || headResp.Header.Get(HeaderContentSHA256) != digest {
		t.Fatalf("HEAD = (%d, sha=%q)", headResp.StatusCode, headResp.Header.Get(HeaderContentSHA256))
	}

	getReq, _ := http.NewRequest(http.MethodGet, srv.URL+CheckpointsPrefix+"sess-1/ckpt-1", nil)
	getReq.Header.Set("Authorization", "Bearer ctrl-tok")
	getResp, err := http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatal(err)
	}
	gotBody, err := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if err != nil || getResp.StatusCode != http.StatusOK || !bytes.Equal(gotBody, payload) {
		t.Fatalf("GET = (%d, %q, %v)", getResp.StatusCode, string(gotBody), err)
	}

	delReq, _ := http.NewRequest(http.MethodDelete, srv.URL+CheckpointsPrefix+"sess-1/ckpt-1", nil)
	delReq.Header.Set("Authorization", "Bearer ctrl-tok")
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE = %d, want 204", delResp.StatusCode)
	}
}
