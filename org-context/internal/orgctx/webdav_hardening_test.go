package orgctx

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestWebDAVWalkDepthAndCollectionCaps(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "dav-caps.sqlite")
	store, err := OpenAndMigrateStore(ctx, "", dbPath, 3, 5*time.Second)
	if err != nil {
		t.Fatalf("OpenAndMigrateStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. Deeply nested WebDAV collection tree exceeding MaxDepth=3 fails closed.
	deepSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimRight(r.URL.Path, "/")
		next := p + "/sub"
		w.WriteHeader(http.StatusMultiStatus)
		_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?>
<d:multistatus xmlns:d="DAV:">
  <d:response><d:href>%s/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>
  <d:response><d:href>%s/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>
</d:multistatus>`, p, next)
	}))
	defer deepSrv.Close()

	idx := NewWebDAVSpaceIndexer(store, nil, nil, nil, deepSrv.Client(), nil)
	_, err = idx.IndexSpace(ctx, WebDAVSpaceConfig{
		TenantID:       "acme",
		SpaceID:        "deep-space",
		WebDAVURL:      deepSrv.URL + "/dav",
		OwnerPrincipal: "user:alice",
		MaxDepth:       3,
	})
	if err == nil || !strings.Contains(err.Error(), "exceeded maximum depth") {
		t.Fatalf("expected maximum depth error, got %v", err)
	}

	// 2. Wide WebDAV collection exceeding MaxCollections=4 fails closed.
	wideSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusMultiStatus)
		var b strings.Builder
		b.WriteString(`<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:">`)
		for i := range 6 {
			fmt.Fprintf(&b, `<d:response><d:href>/dav/dir-%d/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>`, i)
		}
		b.WriteString(`</d:multistatus>`)
		_, _ = w.Write([]byte(b.String()))
	}))
	defer wideSrv.Close()

	idxWide := NewWebDAVSpaceIndexer(store, nil, nil, nil, wideSrv.Client(), nil)
	_, err = idxWide.IndexSpace(ctx, WebDAVSpaceConfig{
		TenantID:       "acme",
		SpaceID:        "wide-space",
		WebDAVURL:      wideSrv.URL + "/dav",
		OwnerPrincipal: "user:alice",
		MaxCollections: 4,
	})
	if err == nil || !strings.Contains(err.Error(), "exceeded maximum collections") {
		t.Fatalf("expected maximum collections error, got %v", err)
	}
}

func TestWebDAVSSRFAndCrossOriginRedirectBlocked(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "dav-ssrf.sqlite")
	store, err := OpenAndMigrateStore(ctx, "", dbPath, 3, 5*time.Second)
	if err != nil {
		t.Fatalf("OpenAndMigrateStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	var evilHits atomic.Int64
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		evilHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer evil.Close()

	// 1. Default NewWebDAVSpaceIndexer (httpClient == nil) blocks loopback & metadata SSRF.
	defaultIdx := NewWebDAVSpaceIndexer(store, nil, nil, nil, nil, nil)
	if _, err := defaultIdx.IndexSpace(ctx, WebDAVSpaceConfig{
		TenantID:       "acme",
		SpaceID:        "loop-space",
		WebDAVURL:      evil.URL + "/dav",
		OwnerPrincipal: "user:alice",
	}); err == nil {
		t.Fatal("expected default WebDAV indexer to block loopback SSRF")
	}
	if _, err := defaultIdx.IndexSpace(ctx, WebDAVSpaceConfig{
		TenantID:       "acme",
		SpaceID:        "meta-space",
		WebDAVURL:      "http://169.254.169.254/latest/meta-data",
		OwnerPrincipal: "user:alice",
	}); err == nil {
		t.Fatal("expected default WebDAV indexer to block metadata SSRF")
	}

	// 2. Cross-origin redirect on WebDAV PROPFIND is rejected even with custom srv.Client().
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, evil.URL+"/steal", http.StatusFound)
	}))
	defer redirSrv.Close()

	redirIdx := NewWebDAVSpaceIndexer(store, nil, map[string]string{"ORG_CONTEXT_WEBDAV_TOKEN": "dav-secret"}, nil, redirSrv.Client(), nil)
	if _, err := redirIdx.IndexSpace(ctx, WebDAVSpaceConfig{
		TenantID:       "acme",
		SpaceID:        "redir-space",
		WebDAVURL:      redirSrv.URL + "/dav",
		OwnerPrincipal: "user:alice",
	}); err == nil {
		t.Fatal("expected cross-origin WebDAV redirect to fail closed")
	}
	if evilHits.Load() != 0 {
		t.Fatalf("evil redirect target received %d hits, want 0", evilHits.Load())
	}
}

func TestOrgCtxOutboundClientsBlockRedirectsAndMetadata(t *testing.T) {
	t.Parallel()

	var evilHits atomic.Int64
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		evilHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer evil.Close()

	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, evil.URL+"/steal", http.StatusFound)
	}))
	defer redir.Close()

	// 1. Authenticator refuses redirect on control-plane introspection.
	auth := NewAuthenticator(AuthConfig{
		ControlPlaneURL:   redir.URL,
		ControlPlaneToken: secret.New("cp-secret"),
	})
	req := httptest.NewRequest(http.MethodPost, "/mcp/org-context", nil)
	req.Header.Set("Authorization", "Bearer worker-tok")
	req.Header.Set(DefaultIdentityHeader, "worker-1")
	if _, err := auth.Authenticate(context.Background(), req); err == nil {
		t.Fatal("expected Authenticator to reject redirect from control-plane")
	}

	// 2. EgressEmbeddingClient refuses redirect and cloud metadata SSRF.
	embedCtx := WithCorrelation(context.Background(), CorrelationAttrs{TenantID: "tenant-a"})
	embRedir, err := NewEgressEmbeddingClient(EmbeddingConfig{
		EgressURL: redir.URL,
		Token:     secret.New("egress-secret"),
	})
	if err != nil {
		t.Fatalf("NewEgressEmbeddingClient: %v", err)
	}
	if _, err := embRedir.Embed(embedCtx, []string{"hello"}); err == nil {
		t.Fatal("expected EgressEmbeddingClient to reject redirect")
	}
	embMeta, err := NewEgressEmbeddingClient(EmbeddingConfig{
		EgressURL: "http://169.254.169.254",
		Token:     secret.New("egress-secret"),
	})
	if err != nil {
		t.Fatalf("NewEgressEmbeddingClient metadata: %v", err)
	}
	if _, err := embMeta.Embed(embedCtx, []string{"hello"}); err == nil {
		t.Fatal("expected EgressEmbeddingClient to block cloud metadata SSRF")
	}

	if evilHits.Load() != 0 {
		t.Fatalf("redirect target received %d hits, want 0", evilHits.Load())
	}
}
