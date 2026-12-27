package content

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
)

type approvalKey struct {
	workstreamID string
	draftSHA256  string
}

// MemoryApprovalStore is a test-only in-memory ApprovalStore. Production
// worker-daemon uses ControlPlaneApprovalStore backed by the Control Plane
// RBAC ledger.
type MemoryApprovalStore struct {
	mu      sync.RWMutex
	byExact map[approvalKey]HumanApproval
	latest  map[string]HumanApproval
}

// NewMemoryApprovalStore returns an initialized test-only MemoryApprovalStore.
func NewMemoryApprovalStore() *MemoryApprovalStore {
	return &MemoryApprovalStore{
		byExact: make(map[approvalKey]HumanApproval),
		latest:  make(map[string]HumanApproval),
	}
}

// Record stores an explicit human approval or rejection decision for tests.
func (s *MemoryApprovalStore) Record(approval HumanApproval) error {
	approval.WorkstreamID = strings.TrimSpace(approval.WorkstreamID)
	approval.DraftSHA256 = strings.TrimSpace(approval.DraftSHA256)
	approval.ApprovedBy = strings.TrimSpace(approval.ApprovedBy)
	if approval.WorkstreamID == "" {
		return fmt.Errorf("%w: workstream_id is required", ErrApprovalInvalid)
	}
	if approval.DraftSHA256 == "" {
		return fmt.Errorf("%w: draft_sha256 is required", ErrApprovalInvalid)
	}
	if approval.Status == "" {
		approval.Status = ApprovalApproved
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byExact == nil {
		s.byExact = make(map[approvalKey]HumanApproval)
	}
	if s.latest == nil {
		s.latest = make(map[string]HumanApproval)
	}
	s.byExact[approvalKey{
		workstreamID: approval.WorkstreamID,
		draftSHA256:  approval.DraftSHA256,
	}] = approval
	s.latest[approval.WorkstreamID] = approval
	return nil
}

// GetApproval looks up the human approval for workstreamID and draftSHA256 in tests.
func (s *MemoryApprovalStore) GetApproval(_ context.Context, workstreamID, draftSHA256 string) (HumanApproval, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if dec, ok := s.byExact[approvalKey{workstreamID: workstreamID, draftSHA256: draftSHA256}]; ok {
		return dec, true, nil
	}
	if dec, ok := s.latest[workstreamID]; ok {
		return dec, true, nil
	}
	return HumanApproval{}, false, nil
}

func TestControlPlaneApprovalStoreValidation(t *testing.T) {
	t.Parallel()
	badConfigs := []ControlPlaneApprovalStoreConfig{
		{},
		{BaseURL: "ftp://cp.example"},
		{BaseURL: "https://cp.example?foo=bar"},
		{BaseURL: "https://cp.example", MaxResponseBytes: -1},
		{BaseURL: "https://cp.example", Timeout: -time.Second},
	}
	for i, cfg := range badConfigs {
		if _, err := NewControlPlaneApprovalStore(cfg); err == nil {
			t.Fatalf("case %d: expected validation error for %+v", i, cfg)
		}
	}
}

func TestControlPlaneApprovalStoreLookupAndFailClosed(t *testing.T) {
	t.Parallel()

	var (
		gotAuth     string
		gotTenant   string
		gotWorker   string
		gotPath     string
		gotDraftSHA string
		hitCount    int
	)
	mode := "approved"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitCount++
		gotAuth = r.Header.Get("Authorization")
		gotTenant = r.Header.Get("X-Tenant-ID")
		gotWorker = r.Header.Get("X-AO-Worker-Identity")
		gotPath = r.URL.Path
		gotDraftSHA = r.URL.Query().Get("draft_sha256")
		switch mode {
		case "approved":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"approval": HumanApproval{
					WorkstreamID: "ws-content-1",
					DraftSHA256:  "sha-abc",
					Status:       ApprovalApproved,
					ApprovedBy:   "editor@example.com",
				},
			})
		case "not_found":
			w.WriteHeader(http.StatusNotFound)
		case "server_error":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("upstream failed with Bearer sk-live-SUPERSECRET999 and echoed tok-cp-123"))
		case "redirect":
			http.Redirect(w, r, "https://attacker.example/steal", http.StatusFound)
		case "oversized":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(strings.Repeat("a", 2048)))
		}
	}))
	t.Cleanup(srv.Close)

	tokFile := filepath.Join(t.TempDir(), "cp-token")
	if err := os.WriteFile(tokFile, []byte("tok-cp-123\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	store, err := NewControlPlaneApprovalStore(ControlPlaneApprovalStoreConfig{
		BaseURL:          srv.URL,
		TokenFile:        tokFile,
		WorkerID:         "worker-content-1",
		TenantID:         "tenant-fallback",
		HTTPClient:       srv.Client(),
		MaxResponseBytes: 1024,
	})
	if err != nil {
		t.Fatalf("NewControlPlaneApprovalStore: %v", err)
	}

	// 1. Approved lookup propagates context tenant ID, bearer token, worker identity, and query params.
	ctx := cp.WithTenantID(context.Background(), "tenant-live")
	dec, found, err := store.GetApproval(ctx, "ws-content-1", "sha-abc")
	if err != nil || !found {
		t.Fatalf("GetApproval(approved) = (%+v, %t, %v)", dec, found, err)
	}
	if dec.ApprovedBy != "editor@example.com" || dec.Status != ApprovalApproved {
		t.Fatalf("unexpected HumanApproval: %+v", dec)
	}
	if gotAuth != "Bearer tok-cp-123" || gotTenant != "tenant-live" || gotWorker != "worker-content-1" ||
		gotPath != "/api/v1/approvals/content/ws-content-1" || gotDraftSHA != "sha-abc" {
		t.Fatalf("unexpected request metadata: auth=%q tenant=%q worker=%q path=%q sha=%q",
			gotAuth, gotTenant, gotWorker, gotPath, gotDraftSHA)
	}

	// 2. 404 returns (zero, false, nil) so VerifyGate pauses cleanly on ErrHumanWait.
	mode = "not_found"
	if _, found, err := store.GetApproval(ctx, "ws-content-1", "sha-missing"); err != nil || found {
		t.Fatalf("GetApproval(404) = (found=%t, err=%v), want (false, nil)", found, err)
	}

	// 3. 500 fails closed and scrubs both canonical Bearer secrets and the resolved opaque token.
	mode = "server_error"
	_, _, err = store.GetApproval(ctx, "ws-content-1", "sha-abc")
	if err == nil {
		t.Fatal("expected HTTP 500 to fail closed")
	}
	if strings.Contains(err.Error(), "SUPERSECRET999") || strings.Contains(err.Error(), "tok-cp-123") {
		t.Fatalf("error leaked secret: %v", err)
	}

	// 4. Redirects are rejected fail-closed even on injected HTTP clients.
	mode = "redirect"
	if _, _, err := store.GetApproval(ctx, "ws-content-1", "sha-abc"); err == nil {
		t.Fatal("expected HTTP redirect to fail closed")
	}

	// 5. Oversized body fails closed.
	mode = "oversized"
	if _, _, err := store.GetApproval(ctx, "ws-content-1", "sha-abc"); err == nil {
		t.Fatal("expected oversized approval response to fail closed")
	}

	// 6. Path traversal in workstream_id fails closed before any HTTP request.
	if _, _, err := store.GetApproval(ctx, "../escape", "sha-abc"); !errors.Is(err, ErrApprovalInvalid) {
		t.Fatalf("path traversal err = %v, want ErrApprovalInvalid", err)
	}

	// 7. Empty tenant ID (neither context nor config) fails closed before any HTTP request.
	mode = "approved"
	noTenantStore, err := NewControlPlaneApprovalStore(ControlPlaneApprovalStoreConfig{
		BaseURL:     srv.URL,
		BearerToken: secret.New("sec-tok-99"),
		HTTPClient:  srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	hitsBefore := hitCount
	if _, _, err := noTenantStore.GetApproval(context.Background(), "ws-content-1", "sha-abc"); !errors.Is(err, ErrApprovalInvalid) {
		t.Fatalf("empty tenant err = %v, want ErrApprovalInvalid", err)
	}
	if hitCount != hitsBefore {
		t.Fatalf("empty tenant lookup made %d HTTP request(s), want 0", hitCount-hitsBefore)
	}

	// 8. BearerToken secret.Secret works when tenant ID is provided via context.
	if _, found, err := noTenantStore.GetApproval(ctx, "ws-content-1", "sha-abc"); err != nil || !found {
		t.Fatalf("BearerToken lookup = (%t, %v)", found, err)
	}
	if gotAuth != "Bearer sec-tok-99" {
		t.Fatalf("gotAuth = %q, want Bearer sec-tok-99", gotAuth)
	}

	// 9. Default (nil) HTTPClient enforces httpx redirect rejection.
	defaultStore, err := NewControlPlaneApprovalStore(ControlPlaneApprovalStoreConfig{
		BaseURL:  "https://cp.internal",
		TenantID: "tenant-default",
	})
	if err != nil {
		t.Fatal(err)
	}
	if defaultStore.httpClient == nil || defaultStore.httpClient.CheckRedirect == nil {
		t.Fatal("expected default HTTPClient with CheckRedirect configured")
	}
	if err := defaultStore.httpClient.CheckRedirect(&http.Request{}, nil); err == nil {
		t.Fatal("expected default HTTPClient CheckRedirect to reject redirects")
	}
}
