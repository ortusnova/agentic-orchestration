package bundles

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestLocalStoreAndS3StoreTenantPrefixIsolationAndFailClosed(t *testing.T) {
	ctx := context.Background()

	// 1. LocalStore with RequireTenant=true fails closed without tenant or with traversal tenant.
	rootDir := filepath.Join(t.TempDir(), "local-bundles")
	local, err := NewLocalStore(LocalStoreConfig{RootDir: rootDir, RequireTenant: true})
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}
	t.Cleanup(func() { _ = local.Close() })

	if _, err := local.Put(ctx, NamespaceBundles, "ws-1/seed.bundle", strings.NewReader("data"), PutOptions{}); err == nil {
		t.Fatal("expected LocalStore.Put without tenant to fail closed")
	}
	for _, badTenant := range []string{"", " ", "../escape", "a/b", "a\\b", "a%2fb"} {
		badCtx := ContextWithTenant(ctx, badTenant)
		if _, err := local.Put(badCtx, NamespaceBundles, "ws-1/seed.bundle", strings.NewReader("data"), PutOptions{}); err == nil {
			t.Fatalf("expected LocalStore.Put with bad tenant %q to fail closed", badTenant)
		}
	}

	ctxA := ContextWithTenant(ctx, "tenant-a")
	ctxB := ContextWithTenant(ctx, "tenant-b")
	if _, err := local.Put(ctxA, NamespaceBundles, "ws-shared/seed.bundle", strings.NewReader("secret-a"), PutOptions{}); err != nil {
		t.Fatalf("tenant-a Put: %v", err)
	}
	// Verify on-disk path is strictly prefixed under tenants/tenant-a/bundles/.
	expectedDisk := filepath.Join(rootDir, "tenants", "tenant-a", "bundles", "ws-shared", "seed.bundle.blob")
	if _, err := os.Stat(expectedDisk); err != nil {
		t.Fatalf("expected tenant-prefixed file at %s: %v", expectedDisk, err)
	}
	// tenant-b must NOT see tenant-a's object at the same logical key.
	if _, _, err := local.Get(ctxB, NamespaceBundles, "ws-shared/seed.bundle"); err != ErrNotFound {
		t.Fatalf("tenant-b Get = %v, want ErrNotFound", err)
	}
	if err := local.Delete(ctxB, NamespaceBundles, "ws-shared/seed.bundle"); err != ErrNotFound {
		t.Fatalf("tenant-b Delete = %v, want ErrNotFound", err)
	}

	// 2. S3Store prefixes every object URL by tenants/<tenantID>/ and fails closed on bad tenant.
	var (
		mu      sync.Mutex
		s3Paths []string
		s3Objs  = map[string][]byte{}
	)
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		s3Paths = append(s3Paths, r.Method+" "+r.URL.Path)
		switch r.Method {
		case http.MethodPut:
			b, _ := io.ReadAll(r.Body)
			s3Objs[r.URL.Path] = b
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			b, ok := s3Objs[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		case http.MethodDelete:
			delete(s3Objs, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer s3Srv.Close()

	s3Store, err := NewS3Store(S3StoreConfig{
		Endpoint:        s3Srv.URL,
		Bucket:          "ao-artifacts",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
		RequireTenant:   true,
		HTTPClient:      s3Srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}
	if _, err := s3Store.Put(ctx, NamespaceCheckpoints, "sess-1/ckpt.tar", strings.NewReader("x"), PutOptions{}); err == nil {
		t.Fatal("expected S3Store.Put without tenant to fail closed")
	}
	if _, err := s3Store.Put(ctxA, NamespaceCheckpoints, "sess-1/ckpt.tar", strings.NewReader("ckpt-a"), PutOptions{}); err != nil {
		t.Fatalf("S3Store tenant-a Put: %v", err)
	}
	if _, _, err := s3Store.Get(ctxB, NamespaceCheckpoints, "sess-1/ckpt.tar"); err != ErrNotFound {
		t.Fatalf("S3Store tenant-b Get = %v, want ErrNotFound", err)
	}
	mu.Lock()
	foundTenantPrefix := false
	for _, p := range s3Paths {
		if p == "PUT /ao-artifacts/tenants/tenant-a/checkpoints/sess-1/ckpt.tar" {
			foundTenantPrefix = true
		}
	}
	mu.Unlock()
	if !foundTenantPrefix {
		t.Fatalf("expected S3 PUT path prefixed with tenants/tenant-a/, got %v", s3Paths)
	}
}

func TestHandlerMultiTenantBundlesAndACPBrokerResumeIsolation(t *testing.T) {
	local, err := NewLocalStore(LocalStoreConfig{RootDir: filepath.Join(t.TempDir(), "b"), RequireTenant: true})
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}
	t.Cleanup(func() { _ = local.Close() })

	grants := map[string]GrantInfo{
		"tok-a":        {Active: true, TenantID: "acme", Job: "job-a"},
		"tok-b":        {Active: true, TenantID: "beta", Job: "job-b"},
		"tok-notenant": {Active: true, TenantID: "", Job: "job-x"},
	}

	h, err := NewHandler(HandlerConfig{
		Store:       local,
		MultiTenant: true,
		IntrospectGrant: func(_ context.Context, token string) (GrantInfo, error) {
			return grants[token], nil
		},
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)

	doReq := func(method, path, tok, contentType string, body io.Reader) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, body)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// 1. Token missing TenantID in MultiTenant mode MUST fail closed (403).
	if rec := doReq(http.MethodPut, "/api/v1/bundles/ws-1/seed.bundle", "tok-notenant", "", strings.NewReader("x")); rec.Code != http.StatusForbidden {
		t.Fatalf("missing tenant grant PUT bundle = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// 2. Cross-tenant isolation on /api/v1/bundles/* and /api/v1/checkpoints/*.
	if rec := doReq(http.MethodPut, "/api/v1/bundles/ws-1/seed.bundle", "tok-a", "", strings.NewReader("acme-bundle")); rec.Code != http.StatusCreated {
		t.Fatalf("acme PUT bundle = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodGet, "/api/v1/bundles/ws-1/seed.bundle", "tok-b", "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("beta GET acme bundle = %d, want 404", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/api/v1/bundles/ws-1/seed.bundle", "tok-a", "", nil); rec.Code != http.StatusOK || rec.Body.String() != "acme-bundle" {
		t.Fatalf("acme GET own bundle = %d body=%q", rec.Code, rec.Body.String())
	}

	// 3. acp-broker cross-worker transcript routes (/v1/workstreams/{ws}/sessions*) with tenant isolation.
	if rec := doReq(http.MethodPut, "/v1/workstreams/ws-1/sessions/sess-1/metadata", "tok-a", "application/json",
		strings.NewReader(`{"workstream_id":"ws-1","session_id":"sess-1","harness":"opencode"}`)); rec.Code != http.StatusOK {
		t.Fatalf("acme PUT metadata = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/v1/workstreams/ws-1/sessions/sess-1/events", "tok-a", "application/json",
		strings.NewReader(`{"events":[{"seq":1,"type":"prompt","text":"hello"}]}`)); rec.Code != http.StatusOK {
		t.Fatalf("acme POST events = %d: %s", rec.Code, rec.Body.String())
	}
	// acme reads full session & lists sessions.
	recSess := doReq(http.MethodGet, "/v1/workstreams/ws-1/sessions/sess-1", "tok-a", "", nil)
	if recSess.Code != http.StatusOK {
		t.Fatalf("acme GET transcript session = %d: %s", recSess.Code, recSess.Body.String())
	}
	var sessDoc struct {
		Metadata map[string]any `json:"metadata"`
		Events   []any          `json:"events"`
	}
	_ = json.Unmarshal(recSess.Body.Bytes(), &sessDoc)
	if sessDoc.Metadata["harness"] != "opencode" || len(sessDoc.Events) != 1 {
		t.Fatalf("unexpected transcript session: %+v", sessDoc)
	}
	recList := doReq(http.MethodGet, "/v1/workstreams/ws-1/sessions", "tok-a", "", nil)
	if recList.Code != http.StatusOK || !strings.Contains(recList.Body.String(), "sess-1") {
		t.Fatalf("acme list transcript sessions = %d body=%s", recList.Code, recList.Body.String())
	}
	// beta cannot read or list acme's transcript sessions!
	if rec := doReq(http.MethodGet, "/v1/workstreams/ws-1/sessions/sess-1", "tok-b", "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("beta GET acme transcript session = %d, want 404", rec.Code)
	}
	recListB := doReq(http.MethodGet, "/v1/workstreams/ws-1/sessions", "tok-b", "", nil)
	var listB struct {
		Sessions []any `json:"sessions"`
	}
	_ = json.Unmarshal(recListB.Body.Bytes(), &listB)
	if len(listB.Sessions) != 0 {
		t.Fatalf("beta leaked acme transcript sessions: %+v", listB.Sessions)
	}

	// 4. acp-broker cross-worker snapshot routes (POST /v1/snapshots, GET /v1/snapshots/{ws}/{sess}/{snap}).
	var snapBuf bytes.Buffer
	mw := multipart.NewWriter(&snapBuf)
	for _, p := range []struct{ name, data string }{
		{"metadata", `{"workstream_id":"ws-1","session_id":"sess-1","commit":"abc123"}`},
		{"bundle", "GIT-BUNDLE-BYTES"},
		{"dirty", "diff --git a/x b/x\n"},
	} {
		w, _ := mw.CreateFormFile(p.name, p.name)
		_, _ = w.Write([]byte(p.data))
	}
	_ = mw.Close()

	recPostSnap := doReq(http.MethodPost, "/v1/snapshots", "tok-a", mw.FormDataContentType(), &snapBuf)
	if recPostSnap.Code != http.StatusCreated {
		t.Fatalf("acme POST /v1/snapshots = %d: %s", recPostSnap.Code, recPostSnap.Body.String())
	}
	var snapResp struct {
		Ref string `json:"ref"`
	}
	_ = json.Unmarshal(recPostSnap.Body.Bytes(), &snapResp)
	if !strings.HasPrefix(snapResp.Ref, "ws-1/sess-1/snap-") {
		t.Fatalf("unexpected snapshot ref: %q", snapResp.Ref)
	}

	// beta CANNOT fetch acme's snapshot!
	if rec := doReq(http.MethodGet, "/v1/snapshots/"+snapResp.Ref, "tok-b", "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("beta GET acme snapshot = %d, want 404", rec.Code)
	}

	// acme fetches its own snapshot with metadata, bundle, and dirty parts intact.
	recGetSnap := doReq(http.MethodGet, "/v1/snapshots/"+snapResp.Ref, "tok-a", "", nil)
	if recGetSnap.Code != http.StatusOK {
		t.Fatalf("acme GET snapshot = %d: %s", recGetSnap.Code, recGetSnap.Body.String())
	}
	_, params, err := mime.ParseMediaType(recGetSnap.Header().Get("Content-Type"))
	if err != nil {
		t.Fatalf("parse snapshot multipart media type: %v", err)
	}
	mr := multipart.NewReader(recGetSnap.Body, params["boundary"])
	gotParts := map[string]string{}
	for {
		part, perr := mr.NextPart()
		if perr == io.EOF {
			break
		}
		if perr != nil {
			t.Fatalf("NextPart: %v", perr)
		}
		b, _ := io.ReadAll(part)
		gotParts[part.FormName()] = string(b)
	}
	if gotParts["bundle"] != "GIT-BUNDLE-BYTES" || gotParts["dirty"] != "diff --git a/x b/x\n" || !strings.Contains(gotParts["metadata"], `"commit":"abc123"`) {
		t.Fatalf("unexpected snapshot parts: %+v", gotParts)
	}
}
