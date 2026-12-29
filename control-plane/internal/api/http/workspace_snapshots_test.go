package apihttp

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type memWorkspaceSnapshotStore struct {
	mu    sync.RWMutex
	blobs map[string]map[string][]byte // tenantID -> key -> bytes
}

func newMemWorkspaceSnapshotStore() *memWorkspaceSnapshotStore {
	return &memWorkspaceSnapshotStore{
		blobs: make(map[string]map[string][]byte),
	}
}

func (s *memWorkspaceSnapshotStore) PutSnapshot(_ context.Context, tenantID domain.TenantID, key string, r io.Reader, expectedSHA256 string, maxBytes int64) (WorkspaceSnapshotMeta, error) {
	if !isSafeSnapshotRef(key) {
		return WorkspaceSnapshotMeta{}, ErrSnapshotInvalidKey
	}
	var data []byte
	var err error
	if maxBytes > 0 {
		data, err = io.ReadAll(io.LimitReader(r, maxBytes+1))
		if err != nil {
			return WorkspaceSnapshotMeta{}, err
		}
		if int64(len(data)) > maxBytes {
			return WorkspaceSnapshotMeta{}, ErrSnapshotTooLarge
		}
	} else {
		data, err = io.ReadAll(r)
		if err != nil {
			return WorkspaceSnapshotMeta{}, err
		}
	}
	sum := sha256.Sum256(data)
	gotSHA := hex.EncodeToString(sum[:])
	if expectedSHA256 != "" && gotSHA != expectedSHA256 {
		return WorkspaceSnapshotMeta{}, ErrSnapshotIntegrityMismatch
	}
	tid := string(tenantID.Normalized())
	s.mu.Lock()
	if s.blobs[tid] == nil {
		s.blobs[tid] = make(map[string][]byte)
	}
	s.blobs[tid][key] = data
	s.mu.Unlock()
	return WorkspaceSnapshotMeta{
		Key:         key,
		Size:        int64(len(data)),
		SHA256:      gotSHA,
		ContentType: "application/gzip",
	}, nil
}

func (s *memWorkspaceSnapshotStore) GetSnapshot(_ context.Context, tenantID domain.TenantID, key string) (io.ReadCloser, WorkspaceSnapshotMeta, error) {
	tid := string(tenantID.Normalized())
	s.mu.RLock()
	data, ok := s.blobs[tid][key]
	s.mu.RUnlock()
	if !ok {
		return nil, WorkspaceSnapshotMeta{}, ErrSnapshotNotFound
	}
	sum := sha256.Sum256(data)
	return io.NopCloser(bytes.NewReader(data)), WorkspaceSnapshotMeta{
		Key:         key,
		Size:        int64(len(data)),
		SHA256:      hex.EncodeToString(sum[:]),
		ContentType: "application/gzip",
	}, nil
}

func (s *memWorkspaceSnapshotStore) HeadSnapshot(_ context.Context, tenantID domain.TenantID, key string) (WorkspaceSnapshotMeta, error) {
	tid := string(tenantID.Normalized())
	s.mu.RLock()
	data, ok := s.blobs[tid][key]
	s.mu.RUnlock()
	if !ok {
		return WorkspaceSnapshotMeta{}, ErrSnapshotNotFound
	}
	sum := sha256.Sum256(data)
	return WorkspaceSnapshotMeta{
		Key:         key,
		Size:        int64(len(data)),
		SHA256:      hex.EncodeToString(sum[:]),
		ContentType: "application/gzip",
	}, nil
}

func makeTestGzipPayload(t *testing.T, body string) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write([]byte(body)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:])
}

type captureHatchetLeaseClient struct {
	*LocalHatchetLeaseClient
	lastSpec LeaseSpec
}

func (c *captureHatchetLeaseClient) StartLease(ctx context.Context, spec LeaseSpec) (LeaseHandle, error) {
	c.lastSpec = spec
	return c.LocalHatchetLeaseClient.StartLease(ctx, spec)
}

func TestWorkspaceSnapshotsTwoTenantIsolationAndCASDedup(t *testing.T) {
	t.Parallel()

	st, err := store.Open(context.Background(), store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a", "tenant-b")

	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	fpEng, err := filespolicy.NewEngine(filespolicy.EngineConfig{
		Policy:        filespolicy.PolicyConfig{SessionProfiles: filespolicy.DefaultSessionProfiles()},
		Catalog:       cat,
		SigningSecret: "test-secret",
	})
	if err != nil {
		t.Fatalf("filespolicy.NewEngine: %v", err)
	}
	snapStore := newMemWorkspaceSnapshotStore()
	hatchetCap := &captureHatchetLeaseClient{LocalHatchetLeaseClient: NewLocalHatchetLeaseClient()}
	mgr, err := NewInteractiveSessionManager(InteractiveSessionConfig{
		Store:         st,
		FilesPolicy:   fpEng,
		Catalog:       cat,
		Hatchet:       hatchetCap,
		SnapshotStore: snapStore,
		DeployEnv:     "dev",
	})
	if err != nil {
		t.Fatalf("NewInteractiveSessionManager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	auth, err := NewAuthenticator(AuthConfig{
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"192.0.2.0/24", "127.0.0.1"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			OperatorGroups: []string{"ao-operators"},
		},
		SystemStore: st,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	// Seed explicit tenant memberships for alice in both tenant-a and tenant-b.
	for _, tid := range []domain.TenantID{"tenant-a", "tenant-b"} {
		if err := st.System(context.Background(), func(sys store.SystemRepos) error {
			_, uerr := sys.Tenants.UpsertMembership(context.Background(), domain.TenantMembership{
				TenantID: tid,
				Issuer:   ProxyIssuer,
				Subject:  "alice",
				Roles:    []domain.Role{domain.RoleOperator},
			})
			return uerr
		}); err != nil {
			t.Fatalf("seed membership %s: %v", tid, err)
		}
	}
	mux := http.NewServeMux()
	RegisterInteractiveSessionRoutes(mux, auth, InteractiveSessionRouteDeps{
		Manager:          mgr,
		FilesPolicy:      fpEng,
		SnapshotStore:    snapStore,
		MaxSnapshotBytes: 4096,
	})

	payload, digest := makeTestGzipPayload(t, "hello sandbox workspace")
	aliceA := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer:     ProxyIssuer,
		Subject:    "alice",
		Username:   "alice",
		TenantID:   "tenant-a",
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodAuthentikProxy,
	})
	wantRef := contentAddressedSnapshotRefForPrincipal("tenant-a", aliceA, digest)
	bareRef := WorkspaceSnapshotPrefix + digest[:24]

	asUserTenant := func(method, path string, body io.Reader, user, tenant string) *http.Request {
		req := httptest.NewRequest(method, "http://ao.example.test"+path, body)
		req.RemoteAddr = "127.0.0.1:42424"
		req.Header.Set("Origin", "http://ao.example.test")
		req.Header.Set("X-authentik-username", user)
		req.Header.Set("X-authentik-uid", user)
		req.Header.Set("X-authentik-groups", "ao-operators")
		req.Header.Set("X-Tenant-ID", tenant)
		return req
	}
	asTenant := func(method, path string, body io.Reader, tenant string) *http.Request {
		return asUserTenant(method, path, body, "alice", tenant)
	}
	// Seed same-tenant peer charlie in tenant-a to verify intra-tenant owner ACL isolation.
	if err := st.System(context.Background(), func(sys store.SystemRepos) error {
		_, uerr := sys.Tenants.UpsertMembership(context.Background(), domain.TenantMembership{
			TenantID: "tenant-a",
			Issuer:   ProxyIssuer,
			Subject:  "charlie",
			Roles:    []domain.Role{domain.RoleOperator},
		})
		return uerr
	}); err != nil {
		t.Fatalf("seed charlie membership: %v", err)
	}

	// 1. HEAD before upload -> 404.
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, asTenant(http.MethodHead, "/api/v1/workspaces/snapshots/"+wantRef, nil, "tenant-a"))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("HEAD before upload = %d, want 404", rr.Code)
	}

	// 2. Reject non-gzip garbage fail-closed -> 400.
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, asTenant(http.MethodPost, "/api/v1/workspaces/snapshots", bytes.NewReader([]byte("not gzip")), "tenant-a"))
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("POST non-gzip = %d, want 400", rr.Code)
	}

	// 3. Reject oversized payload -> 413.
	var highEntropy bytes.Buffer
	highEntropy.Write([]byte{0x1f, 0x8b})
	highEntropy.Write(bytes.Repeat([]byte{0x42}, 5000))
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, asTenant(http.MethodPost, "/api/v1/workspaces/snapshots", bytes.NewReader(highEntropy.Bytes()), "tenant-a"))
	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("POST oversized = %d, want 413", rr.Code)
	}

	// 4. Upload valid snapshot as tenant-a -> 201 Created.
	req := asTenant(http.MethodPost, "/api/v1/workspaces/snapshots", bytes.NewReader(payload), "tenant-a")
	req.Header.Set(headerWorkspaceSnapshotSHA256, digest)
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, req)
	if rr.Code != http.StatusCreated {
		t.Fatalf("POST snapshot = %d, want 201 (body=%s)", rr.Code, rr.Body.String())
	}
	if gotCL := rr.Header().Get("Content-Length"); gotCL != "" {
		t.Fatalf("POST JSON response must not carry blob Content-Length header, got %q", gotCL)
	}
	var postResp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &postResp); err != nil {
		t.Fatalf("decode POST response: %v", err)
	}
	if postResp["snapshot_ref"] != wantRef || postResp["sha256"] != digest || postResp["cached"] != false {
		t.Fatalf("unexpected POST response: %#v", postResp)
	}

	// 5. Repeat upload with same X-Content-SHA256 -> 200 OK cached=true (CAS dedup).
	req = asTenant(http.MethodPost, "/api/v1/workspaces/snapshots", bytes.NewReader(payload), "tenant-a")
	req.Header.Set(headerWorkspaceSnapshotSHA256, digest)
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("repeat POST snapshot = %d, want 200 (body=%s)", rr.Code, rr.Body.String())
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &postResp); err != nil {
		t.Fatalf("decode repeat POST response: %v", err)
	}
	if postResp["cached"] != true {
		t.Fatalf("expected cached=true, got %#v", postResp)
	}

	// 6. tenant-a owner can HEAD (by scoped ref or bare CAS ref) and GET the snapshot.
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, asTenant(http.MethodHead, "/api/v1/workspaces/snapshots/"+wantRef, nil, "tenant-a"))
	if rr.Code != http.StatusOK || rr.Header().Get(headerWorkspaceSnapshotSHA256) != digest || rr.Header().Get(headerWorkspaceSnapshotRef) != wantRef {
		t.Fatalf("tenant-a HEAD = %d sha=%q ref=%q, want 200 %q %q", rr.Code, rr.Header().Get(headerWorkspaceSnapshotSHA256), rr.Header().Get(headerWorkspaceSnapshotRef), digest, wantRef)
	}
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, asTenant(http.MethodHead, "/api/v1/workspaces/snapshots/"+bareRef, nil, "tenant-a"))
	if rr.Code != http.StatusOK || rr.Header().Get(headerWorkspaceSnapshotRef) != wantRef {
		t.Fatalf("tenant-a bare HEAD = %d ref=%q, want 200 %q", rr.Code, rr.Header().Get(headerWorkspaceSnapshotRef), wantRef)
	}
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, asTenant(http.MethodGet, "/api/v1/workspaces/snapshots/"+wantRef, nil, "tenant-a"))
	if rr.Code != http.StatusOK || !bytes.Equal(rr.Body.Bytes(), payload) {
		t.Fatalf("tenant-a GET = %d len=%d, want 200 len=%d", rr.Code, rr.Body.Len(), len(payload))
	}

	// 6b. Intra-tenant owner ACL isolation: same-tenant non-approver charlie MUST be denied (403)
	//     when accessing alice's scoped snapshot ref via HEAD, GET, or session SeedCheckpointRef.
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, asUserTenant(http.MethodHead, "/api/v1/workspaces/snapshots/"+wantRef, nil, "charlie", "tenant-a"))
	if rr.Code != http.StatusForbidden {
		t.Fatalf("same-tenant peer charlie HEAD = %d, want 403", rr.Code)
	}
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, asUserTenant(http.MethodGet, "/api/v1/workspaces/snapshots/"+wantRef, nil, "charlie", "tenant-a"))
	if rr.Code != http.StatusForbidden {
		t.Fatalf("same-tenant peer charlie GET = %d, want 403", rr.Code)
	}
	charlieA := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer:     ProxyIssuer,
		Subject:    "charlie",
		Username:   "charlie",
		TenantID:   "tenant-a",
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodAuthentikProxy,
	})
	if _, err := mgr.Create(context.Background(), charlieA, CreateSessionRequest{
		Profile:           "standard",
		WorkspaceURI:      "scratch://local-repo",
		SeedCheckpointRef: wantRef,
	}); err == nil {
		t.Fatal("expected same-tenant peer charlie Create with alice's seed_checkpoint_ref to fail closed")
	}

	// 7. Two-tenant isolation: tenant-b MUST be rejected (403/404) on HEAD, GET, and session creation.
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, asTenant(http.MethodHead, "/api/v1/workspaces/snapshots/"+wantRef, nil, "tenant-b"))
	if rr.Code != http.StatusNotFound && rr.Code != http.StatusForbidden {
		t.Fatalf("tenant-b HEAD = %d, want 404 or 403", rr.Code)
	}
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, asTenant(http.MethodGet, "/api/v1/workspaces/snapshots/"+wantRef, nil, "tenant-b"))
	if rr.Code != http.StatusNotFound && rr.Code != http.StatusForbidden {
		t.Fatalf("tenant-b GET = %d, want 404 or 403", rr.Code)
	}

	aliceB := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer:     ProxyIssuer,
		Subject:    "alice-b",
		Username:   "alice",
		TenantID:   "tenant-b",
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodAuthentikProxy,
	})
	if _, err := mgr.Create(context.Background(), aliceB, CreateSessionRequest{
		Profile:           "standard",
		WorkspaceURI:      "scratch://local-repo",
		SeedCheckpointRef: wantRef,
	}); err == nil {
		t.Fatal("expected tenant-b session Create with tenant-a seed_checkpoint_ref to fail closed")
	}

	// 8. tenant-a session Create succeeds and passes ResumeCheckpointRef into LeaseSpec.
	created, err := mgr.Create(context.Background(), aliceA, CreateSessionRequest{
		Profile:           "standard",
		WorkspaceURI:      "scratch://local-repo",
		SeedCheckpointRef: wantRef,
	})
	if err != nil {
		t.Fatalf("tenant-a session Create: %v", err)
	}
	if created.Session.CheckpointRef != wantRef {
		t.Fatalf("created.Session.CheckpointRef = %q, want %q", created.Session.CheckpointRef, wantRef)
	}
	if hatchetCap.lastSpec.ResumeCheckpointRef != wantRef {
		t.Fatalf("LeaseSpec.ResumeCheckpointRef = %q, want %q", hatchetCap.lastSpec.ResumeCheckpointRef, wantRef)
	}
}
