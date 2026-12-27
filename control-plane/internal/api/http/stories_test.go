package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func newTestStoriesEnv(t *testing.T, requireMFA bool) (*http.ServeMux, *store.Store, *int) {
	t.Helper()
	st, err := store.Open(context.Background(), store.Config{
		Now: func() time.Time { return time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	auth, err := NewAuthenticator(AuthConfig{
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"192.0.2.0/24", "127.0.0.1/32"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			ApproverGroups: []string{"ao-approvers"},
			PlannerGroups:  []string{"ao-planners"},
			OperatorGroups: []string{"ao-operators"},
		},
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "approver-token",
				Subject:  "sub-approver",
				Username: "alice",
				Name:     "Alice Approver",
				TenantID: testTenantID,
				Roles:    []domain.Role{domain.RoleApprover},
			},
			{
				Token:    "planner-token",
				Subject:  "sub-planner",
				Username: "bob",
				Name:     "Bob Planner",
				TenantID: testTenantID,
				Roles:    []domain.Role{domain.RolePlanner},
			},
			{
				Token:    "operator-token",
				Subject:  "sub-operator",
				Username: "carol",
				Name:     "Carol Operator",
				TenantID: testTenantID,
				Roles:    []domain.Role{domain.RoleOperator},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	changes := 0
	handler, err := NewStoriesHandler(StoriesConfig{
		Auth:           auth,
		Store:          st,
		RequireMFA:     requireMFA,
		OnStoryChanged: func(string) { changes++ },
	})
	if err != nil {
		t.Fatalf("NewStoriesHandler: %v", err)
	}

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)
	return mux, st, &changes
}

func TestStories_CRUDAndRBACApprovalAudit(t *testing.T) {
	mux, st, changes := newTestStoriesEnv(t, false)

	// 1. Unauthenticated fails closed (401).
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/stories", http.NoBody))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /api/v1/stories = %d, want 401", rec.Code)
	}

	// 2. Operator cannot create a story (403).
	createBody := `{"id":"story-1","project":"demo","title":"Build work ledger","dependencies":["story-0"]}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/stories", bytes.NewBufferString(createBody))
	req.Header.Set("Authorization", "Bearer operator-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("operator POST /api/v1/stories = %d, want 403", rec.Code)
	}

	// 3. Planner creates native Postgres story (201).
	req = httptest.NewRequest(http.MethodPost, "/api/v1/stories", bytes.NewBufferString(createBody))
	req.Header.Set("Authorization", "Bearer planner-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("planner POST /api/v1/stories = %d, want 201; body=%s", rec.Code, rec.Body.String())
	}
	var createResp struct {
		Story        StoryDTO             `json:"story"`
		Dependencies []StoryDependencyDTO `json:"dependencies"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &createResp); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if createResp.Story.ID != "story-1" || createResp.Story.Source != domain.StorySourceNative || createResp.Story.Status != domain.StoryStatusDraft {
		t.Fatalf("unexpected created story: %+v", createResp.Story)
	}
	if createResp.Story.CreatedBy != "user:bob" || len(createResp.Dependencies) != 1 || createResp.Dependencies[0].BlockerID != "story-0" {
		t.Fatalf("unexpected creator/deps: %+v", createResp)
	}

	// 4. Operator can list and inspect the story.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/stories?project=demo&source=native", http.NoBody)
	req.Header.Set("Authorization", "Bearer operator-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/stories = %d, want 200", rec.Code)
	}
	var listResp struct {
		Stories []StoryDTO `json:"stories"`
		Total   int        `json:"total"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode list response: %v", err)
	}
	if listResp.Total != 1 || len(listResp.Stories) != 1 || listResp.Stories[0].ID != "story-1" {
		t.Fatalf("unexpected list response: %+v", listResp)
	}

	// 5. Planner is denied approve/reject/cancel (403 fail-closed).
	for _, action := range []string{"approve", "reject", "cancel"} {
		req = httptest.NewRequest(http.MethodPost, "/api/v1/stories/story-1/"+action, bytes.NewBufferString(`{"reason":"try"}`))
		req.Header.Set("Authorization", "Bearer planner-token")
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("planner POST /api/v1/stories/story-1/%s = %d, want 403", action, rec.Code)
		}
	}

	// 6. Approver approves story and appends immutable approval_audit row.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/stories/story-1/approve", bytes.NewBufferString(`{"reason":"looks good"}`))
	req.Header.Set("Authorization", "Bearer approver-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("approver approve = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var decResp StoryDecisionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &decResp); err != nil {
		t.Fatalf("decode approve response: %v", err)
	}
	if decResp.StoryID != "story-1" || decResp.Status != domain.StoryStatusApproved || decResp.Decision != domain.DecisionApprove || decResp.AuditID <= 0 {
		t.Fatalf("unexpected approve response: %+v", decResp)
	}

	// 7. Approver rejects then cancels; verify all 3 audit rows recorded chronologically.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/stories/story-1/reject", bytes.NewBufferString(`{"reason":"needs revision"}`))
	req.Header.Set("Authorization", "Bearer approver-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("approver reject = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/stories/story-1/cancel", bytes.NewBufferString(`{"comment":"superseded"}`))
	req.Header.Set("Authorization", "Bearer approver-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("approver cancel = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// 8. GET /api/v1/stories/story-1 returns story + dependencies + full audit log.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/stories/story-1", http.NoBody)
	req.Header.Set("Authorization", "Bearer operator-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/stories/story-1 = %d, want 200", rec.Code)
	}
	var getResp struct {
		Story        StoryDTO             `json:"story"`
		Dependencies []StoryDependencyDTO `json:"dependencies"`
		Audit        []ApprovalAuditDTO   `json:"audit"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &getResp); err != nil {
		t.Fatalf("decode get response: %v", err)
	}
	if getResp.Story.Status != domain.StoryStatusCanceled || len(getResp.Audit) != 3 {
		t.Fatalf("unexpected get story response: status=%s audit_len=%d", getResp.Story.Status, len(getResp.Audit))
	}
	if getResp.Audit[0].Decision != domain.DecisionApprove || getResp.Audit[1].Decision != domain.DecisionReject || getResp.Audit[2].Decision != domain.DecisionCancel {
		t.Fatalf("unexpected audit sequence: %+v", getResp.Audit)
	}
	if getResp.Audit[0].Principal != "user:alice" || getResp.Audit[0].AuthMethod != domain.AuthMethodBearerToken {
		t.Fatalf("unexpected audit principal metadata: %+v", getResp.Audit[0])
	}
	if *changes != 4 {
		t.Fatalf("OnStoryChanged count = %d, want 4", *changes)
	}
	// Verify directly in store too.
	var audits []domain.ApprovalRecord
	err := st.Read(context.Background(), testTenantID, func(repos store.Repos) error {
		var listErr error
		audits, listErr = repos.Approvals.ListApprovalAudit(context.Background(), store.ApprovalAuditFilter{StoryID: "story-1"})
		return listErr
	})
	if err != nil || len(audits) != 3 {
		t.Fatalf("store.ListApprovalAudit = %d, err=%v", len(audits), err)
	}
}

func TestStories_ApproverMFARequiredAndCSRFEnforced(t *testing.T) {
	mux, st, _ := newTestStoriesEnv(t, true)
	if err := st.WithTx(context.Background(), testTenantID, func(repos store.Repos) error {
		_, err := repos.Work.CreateStory(context.Background(), domain.Story{
			ID:      "story-mfa",
			Project: "demo",
			Title:   "Sensitive change",
			Source:  domain.StorySourceNative,
			Status:  domain.StoryStatusDraft,
		})
		return err
	}); err != nil {
		t.Fatalf("CreateStory: %v", err)
	}

	// Cross-origin proxy request is rejected by RequireOrigin (403 csrf_forbidden).
	crossReq := httptest.NewRequest(http.MethodPost, "https://ao.example.com/api/v1/stories/story-mfa/approve", bytes.NewBufferString(`{}`))
	crossReq.Header.Set("X-authentik-username", "alice")
	crossReq.Header.Set("X-authentik-groups", "ao-approvers")
	crossReq.Header.Set("X-authentik-amr", "hwk,mfa")
	crossReq.Header.Set("Origin", "https://evil.example.com")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, crossReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-origin approve = %d, want 403", rec.Code)
	}

	// Same-origin proxy approver without MFA is rejected (403 mfa_required).
	noMFAReq := httptest.NewRequest(http.MethodPost, "https://ao.example.com/api/v1/stories/story-mfa/approve", bytes.NewBufferString(`{}`))
	noMFAReq.Header.Set("X-authentik-username", "alice")
	noMFAReq.Header.Set("X-authentik-groups", "ao-approvers")
	noMFAReq.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	noMFAReq.Header.Set("Origin", "https://ao.example.com")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, noMFAReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("no-MFA approve = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// Same-origin proxy approver WITH WebAuthn/MFA AMR succeeds and records AMR in audit.
	mfaReq := httptest.NewRequest(http.MethodPost, "https://ao.example.com/api/v1/stories/story-mfa/approve", bytes.NewBufferString(`{"reason":"verified"}`))
	mfaReq.Header.Set("X-authentik-username", "alice")
	mfaReq.Header.Set("X-authentik-groups", "ao-approvers")
	mfaReq.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	mfaReq.Header.Set("X-authentik-amr", "hwk,mfa")
	mfaReq.Header.Set("Origin", "https://ao.example.com")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, mfaReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("MFA approve = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var audits []domain.ApprovalRecord
	err := st.Read(context.Background(), testTenantID, func(repos store.Repos) error {
		var listErr error
		audits, listErr = repos.Approvals.ListApprovalAudit(context.Background(), store.ApprovalAuditFilter{StoryID: "story-mfa"})
		return listErr
	})
	if err != nil || len(audits) != 1 {
		t.Fatalf("expected 1 audit record, got %d (err=%v)", len(audits), err)
	}
	if len(audits[0].AMR) != 2 || audits[0].AuthMethod != domain.AuthMethodAuthentikProxy {
		t.Fatalf("unexpected audit AMR/method: %+v", audits[0])
	}
}
