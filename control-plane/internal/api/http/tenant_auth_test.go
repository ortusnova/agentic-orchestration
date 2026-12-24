package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func seedTenants(t *testing.T, st *store.Store, ids ...domain.TenantID) {
	t.Helper()
	ctx := context.Background()
	if err := st.System(ctx, func(sys system.Repos) error {
		for _, id := range ids {
			if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
				ID:     id,
				Slug:   string(id),
				Name:   string(id),
				Status: domain.TenantStatusActive,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seedTenants: %v", err)
	}
}

func TestMultiTenantAuth_FailsClosedOnEmptyTenantID(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	st, err := store.Open(ctx, store.Config{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a")

	auth, err := NewAuthenticator(AuthConfig{
		MultiTenant:       true,
		SystemStore:       st,
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"127.0.0.1/32"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			OperatorGroups: []string{"ops"},
		},
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "unbound-bearer-token",
				Subject:  "sub-unbound",
				Username: "unbound",
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
			{
				Token:    "bound-a-token",
				Subject:  "sub-a",
				Username: "alice",
				TenantID: "tenant-a",
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	auth.RegisterAuthRoutes(mux)
	storiesH, err := NewStoriesHandler(StoriesConfig{Auth: auth, Store: st})
	if err != nil {
		t.Fatalf("NewStoriesHandler: %v", err)
	}
	storiesH.RegisterRoutes(mux)
	RegisterAORoutes(mux, auth, AORouteDeps{Store: st})

	// 1. Static bearer token with empty TenantID fails closed (403) on /api/me, /api/v1/stories, /api/ao/goals.
	for _, path := range []string{"/api/me", "/api/v1/stories", "/api/ao/goals"} {
		req := httptest.NewRequest(http.MethodGet, path, http.NoBody)
		req.Header.Set("Authorization", "Bearer unbound-bearer-token")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("multi-tenant unbound bearer GET %s = %d, want 403; body=%s", path, rec.Code, rec.Body.String())
		}
	}

	// 2. Trusted proxy request with no tenant header and no tenant_memberships fails closed (403).
	proxyReq := httptest.NewRequest(http.MethodGet, "/api/v1/stories", http.NoBody)
	proxyReq.RemoteAddr = "127.0.0.1:41234"
	proxyReq.Header.Set("X-authentik-username", "no-tenant-user")
	proxyReq.Header.Set("X-authentik-groups", "ops")
	proxyRec := httptest.NewRecorder()
	mux.ServeHTTP(proxyRec, proxyReq)
	if proxyRec.Code != http.StatusForbidden {
		t.Fatalf("multi-tenant proxy without tenant header = %d, want 403; body=%s", proxyRec.Code, proxyRec.Body.String())
	}

	// 3. Trusted proxy request WITH X-Authentik-Tenant-ID succeeds and exposes tenant_id on /api/me.
	okProxyReq := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	okProxyReq.RemoteAddr = "127.0.0.1:41234"
	okProxyReq.Header.Set("X-authentik-username", "alice-proxy")
	okProxyReq.Header.Set("X-authentik-groups", "ops")
	okProxyReq.Header.Set("X-Authentik-Tenant-ID", "tenant-a")
	okProxyRec := httptest.NewRecorder()
	mux.ServeHTTP(okProxyRec, okProxyReq)
	if okProxyRec.Code != http.StatusOK {
		t.Fatalf("multi-tenant proxy with tenant header = %d, want 200; body=%s", okProxyRec.Code, okProxyRec.Body.String())
	}
	var me meResponse
	if err := json.Unmarshal(okProxyRec.Body.Bytes(), &me); err != nil {
		t.Fatalf("decode /api/me: %v", err)
	}
	if me.TenantID != "tenant-a" || me.Identity.TenantID != "tenant-a" {
		t.Fatalf("/api/me tenant_id = (%q, %q), want tenant-a", me.TenantID, me.Identity.TenantID)
	}

	// 4. Static bearer token WITH TenantID succeeds and exposes tenant_id on /api/me.
	okBearerReq := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	okBearerReq.Header.Set("Authorization", "Bearer bound-a-token")
	okBearerRec := httptest.NewRecorder()
	mux.ServeHTTP(okBearerRec, okBearerReq)
	if okBearerRec.Code != http.StatusOK {
		t.Fatalf("multi-tenant bound bearer /api/me = %d, want 200; body=%s", okBearerRec.Code, okBearerRec.Body.String())
	}
	var meBearer meResponse
	if err := json.Unmarshal(okBearerRec.Body.Bytes(), &meBearer); err != nil {
		t.Fatalf("decode /api/me bearer: %v", err)
	}
	if meBearer.TenantID != "tenant-a" {
		t.Fatalf("bearer /api/me tenant_id = %q, want tenant-a", meBearer.TenantID)
	}
}

func TestMultiTenantAuth_RevokedMembershipInvalidatesSessionCookieImmediately(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	st, err := store.Open(ctx, store.Config{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a")

	const (
		issuer  = "https://idp.example.test"
		subject = "oidc-sub-alice"
	)
	if err := st.System(ctx, func(sys system.Repos) error {
		_, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer:   issuer,
			Subject:  subject,
			TenantID: "tenant-a",
			Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner},
		})
		return err
	}); err != nil {
		t.Fatalf("UpsertMembership: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		MultiTenant:   true,
		SystemStore:   st,
		SessionSecret: "multi-tenant-session-secret-0123456789",
		OIDC: &OIDCConfig{
			Issuer:      issuer,
			ClientID:    "ao-web",
			RedirectURL: "https://ao.example.test/api/auth/callback",
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	auth.RegisterAuthRoutes(mux)
	storiesH, err := NewStoriesHandler(StoriesConfig{Auth: auth, Store: st})
	if err != nil {
		t.Fatalf("NewStoriesHandler: %v", err)
	}
	storiesH.RegisterRoutes(mux)

	// Issue a valid signed HMAC session cookie for the OIDC principal.
	cookieVal, err := auth.signer.issueSession(domain.Principal{
		TenantID:   "tenant-a",
		Issuer:     issuer,
		Subject:    subject,
		Username:   "alice",
		Name:       "Alice",
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner},
		AuthMethod: domain.AuthMethodOIDC,
	})
	if err != nil {
		t.Fatalf("issueSession: %v", err)
	}

	doCookieReq := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "https://ao.example.test"+path, strings.NewReader(body))
		req.Header.Set("Origin", "https://ao.example.test")
		req.AddCookie(&http.Cookie{Name: DefaultSessionCookieName, Value: cookieVal})
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// 1. Before revocation: cookie authenticates and can create stories.
	if rec := doCookieReq(http.MethodGet, "/api/me", ""); rec.Code != http.StatusOK {
		t.Fatalf("before revoke GET /api/me = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec := doCookieReq(http.MethodPost, "/api/v1/stories", `{"id":"s-before","project":"demo","title":"Before revoke"}`); rec.Code != http.StatusCreated {
		t.Fatalf("before revoke POST /api/v1/stories = %d, want 201; body=%s", rec.Code, rec.Body.String())
	}

	// 2. Demote roles in tenant_memberships to operator-only -> planner route immediately returns 403!
	if err := st.System(ctx, func(sys system.Repos) error {
		_, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer:   issuer,
			Subject:  subject,
			TenantID: "tenant-a",
			Roles:    []domain.Role{domain.RoleOperator},
		})
		return err
	}); err != nil {
		t.Fatalf("demote membership: %v", err)
	}
	if rec := doCookieReq(http.MethodPost, "/api/v1/stories", `{"id":"s-demoted","project":"demo","title":"Should fail"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("after role demotion POST /api/v1/stories = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// 3. Delete tenant_membership -> existing unexpired HMAC session cookie is IMMEDIATELY rejected (401)!
	if err := st.System(ctx, func(sys system.Repos) error {
		return sys.Tenants.DeleteMembership(ctx, issuer, subject, "tenant-a")
	}); err != nil {
		t.Fatalf("DeleteMembership: %v", err)
	}
	for _, path := range []string{"/api/me", "/api/v1/stories"} {
		rec := doCookieReq(http.MethodGet, path, "")
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("after membership revoke GET %s = %d, want 401; body=%s", path, rec.Code, rec.Body.String())
		}
	}
}

func TestMultiTenantAuth_UnverifiedSelectorCannotSwitchTenants(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	st, err := store.Open(ctx, store.Config{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a", "tenant-b", "tenant-c")

	// Seed a multi-tenant user holding verified memberships in tenant-a and tenant-b (NOT tenant-c).
	if err := st.System(ctx, func(sys system.Repos) error {
		if _, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer:   ProxyIssuer,
			Subject:  "multi-user",
			TenantID: "tenant-a",
			Roles:    []domain.Role{domain.RoleOperator},
		}); err != nil {
			return err
		}
		_, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer:   ProxyIssuer,
			Subject:  "multi-user",
			TenantID: "tenant-b",
			Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner},
		})
		return err
	}); err != nil {
		t.Fatalf("seed memberships: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		MultiTenant:       true,
		SystemStore:       st,
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"127.0.0.1/32"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			OperatorGroups: []string{"ops"},
		},
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "tenant-a-token",
				Subject:  "sub-a",
				Username: "alice",
				TenantID: "tenant-a",
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner},
			},
			{
				Token:    "tenant-b-token",
				Subject:  "sub-b",
				Username: "bob",
				TenantID: "tenant-b",
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner},
			},
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	auth.RegisterAuthRoutes(mux)
	storiesH, err := NewStoriesHandler(StoriesConfig{Auth: auth, Store: st})
	if err != nil {
		t.Fatalf("NewStoriesHandler: %v", err)
	}
	storiesH.RegisterRoutes(mux)

	// 1. Tenant A bearer token attempting ?tenant_id=tenant-b is rejected 403.
	qReq := httptest.NewRequest(http.MethodGet, "/api/v1/stories?tenant_id=tenant-b", http.NoBody)
	qReq.Header.Set("Authorization", "Bearer tenant-a-token")
	qRec := httptest.NewRecorder()
	mux.ServeHTTP(qRec, qReq)
	if qRec.Code != http.StatusForbidden {
		t.Fatalf("query tenant switch = %d, want 403; body=%s", qRec.Code, qRec.Body.String())
	}

	// 2. Tenant A bearer token attempting X-Tenant-ID: tenant-b header is rejected 403.
	hReq := httptest.NewRequest(http.MethodGet, "/api/v1/stories", http.NoBody)
	hReq.Header.Set("Authorization", "Bearer tenant-a-token")
	hReq.Header.Set("X-Tenant-ID", "tenant-b")
	hRec := httptest.NewRecorder()
	mux.ServeHTTP(hRec, hReq)
	if hRec.Code != http.StatusForbidden {
		t.Fatalf("header tenant switch = %d, want 403; body=%s", hRec.Code, hRec.Body.String())
	}

	// 3. Tenant A POST body containing {"tenant_id":"tenant-b"} still writes strictly to tenant-a!
	bodyReq := httptest.NewRequest(http.MethodPost, "/api/v1/stories", strings.NewReader(`{"id":"story-body-spoof","project":"demo","title":"Body spoof","tenant_id":"tenant-b"}`))
	bodyReq.Header.Set("Authorization", "Bearer tenant-a-token")
	bodyRec := httptest.NewRecorder()
	mux.ServeHTTP(bodyRec, bodyReq)
	if bodyRec.Code != http.StatusCreated {
		t.Fatalf("POST story with extra body tenant_id = %d, want 201; body=%s", bodyRec.Code, bodyRec.Body.String())
	}
	// Verify story is ONLY in tenant-a and NOT in tenant-b.
	var storiesInB []domain.Story
	if err := st.Read(ctx, "tenant-b", func(repos store.Repos) error {
		var listErr error
		storiesInB, listErr = repos.Work.ListStories(ctx, store.StoryFilter{})
		return listErr
	}); err != nil {
		t.Fatalf("read tenant-b stories: %v", err)
	}
	if len(storiesInB) != 0 {
		t.Fatalf("body tenant_id leaked story into tenant-b: %+v", storiesInB)
	}

	// 4. Multi-membership user can switch between verified tenant-a and tenant-b, but NOT unverified tenant-c.
	selB := httptest.NewRequest(http.MethodGet, "/api/me?tenant_id=tenant-b", http.NoBody)
	selB.RemoteAddr = "127.0.0.1:41234"
	selB.Header.Set("X-authentik-username", "multi-user")
	selB.Header.Set("X-authentik-groups", "ops")
	selBRec := httptest.NewRecorder()
	mux.ServeHTTP(selBRec, selB)
	if selBRec.Code != http.StatusOK {
		t.Fatalf("verified multi-membership selector tenant-b = %d, want 200; body=%s", selBRec.Code, selBRec.Body.String())
	}
	var meB meResponse
	_ = json.Unmarshal(selBRec.Body.Bytes(), &meB)
	if meB.TenantID != "tenant-b" || !meB.CanPlan {
		t.Fatalf("expected tenant-b with planner role from membership, got %+v", meB)
	}

	selC := httptest.NewRequest(http.MethodGet, "/api/me?tenant_id=tenant-c", http.NoBody)
	selC.RemoteAddr = "127.0.0.1:41234"
	selC.Header.Set("X-authentik-username", "multi-user")
	selC.Header.Set("X-authentik-groups", "ops")
	selCRec := httptest.NewRecorder()
	mux.ServeHTTP(selCRec, selC)
	if selCRec.Code != http.StatusForbidden {
		t.Fatalf("unverified tenant-c selector = %d, want 403; body=%s", selCRec.Code, selCRec.Body.String())
	}
}

func TestMultiTenantHTTP_CrossTenantIsolationStoriesSessionsGoalsAndReaper(t *testing.T) {
	ctx := context.Background()
	clk := newTestSessionClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	st, err := store.Open(ctx, store.Config{Now: clk.Now})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a", "tenant-b")

	auth, err := NewAuthenticator(AuthConfig{
		MultiTenant: true,
		SystemStore: st,
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "tok-a",
				Subject:  "sub-a",
				Username: "alice",
				TenantID: "tenant-a",
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
			{
				Token:    "tok-b",
				Subject:  "sub-b",
				Username: "bob",
				TenantID: "tenant-b",
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
		},
		Now: clk.Now,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	fpEngine := newTestFilesPolicyEngine(t, clk.Now)
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	sessMgr, err := NewInteractiveSessionManager(InteractiveSessionConfig{
		Store:       st,
		FilesPolicy: fpEngine,
		Catalog:     cat,
		Hatchet:     NewLocalHatchetLeaseClient(),
		MultiTenant: true,
		DeployEnv:   "dev",
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewInteractiveSessionManager: %v", err)
	}
	t.Cleanup(func() { _ = sessMgr.Close() })

	mux := http.NewServeMux()
	storiesH, err := NewStoriesHandler(StoriesConfig{Auth: auth, Store: st})
	if err != nil {
		t.Fatalf("NewStoriesHandler: %v", err)
	}
	storiesH.RegisterRoutes(mux)
	RegisterAORoutes(mux, auth, AORouteDeps{Store: st})
	RegisterInteractiveSessionRoutes(mux, auth, InteractiveSessionRouteDeps{
		Manager:     sessMgr,
		FilesPolicy: fpEngine,
	})

	doReq := func(token, method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// 1. Tenant A creates a story, a goal, and an interactive session.
	recStory := doReq("tok-a", http.MethodPost, "/api/v1/stories", `{"id":"story-tenant-a","project":"demo","title":"Tenant A secret story"}`)
	if recStory.Code != http.StatusCreated {
		t.Fatalf("Tenant A create story = %d; body=%s", recStory.Code, recStory.Body.String())
	}

	recGoal := doReq("tok-a", http.MethodPost, "/api/ao/goals", `{"id":"goal-tenant-a","title":"Tenant A secret goal","project":"demo"}`)
	if recGoal.Code != http.StatusCreated {
		t.Fatalf("Tenant A create goal = %d; body=%s", recGoal.Code, recGoal.Body.String())
	}

	recSessA := doReq("tok-a", http.MethodPost, "/api/v1/sessions", `{"session_id":"sess-tenant-a","profile":"standard","workspace_uri":"scratch://alice","idle_timeout_seconds":60}`)
	if recSessA.Code != http.StatusCreated {
		t.Fatalf("Tenant A create session = %d; body=%s", recSessA.Code, recSessA.Body.String())
	}

	// 2. Tenant B sees EMPTY lists and 404 on every Tenant A resource!
	recListStoriesB := doReq("tok-b", http.MethodGet, "/api/v1/stories", "")
	if recListStoriesB.Code != http.StatusOK {
		t.Fatalf("Tenant B list stories = %d", recListStoriesB.Code)
	}
	var storiesResp struct {
		Total int `json:"total"`
	}
	_ = json.Unmarshal(recListStoriesB.Body.Bytes(), &storiesResp)
	if storiesResp.Total != 0 {
		t.Fatalf("Tenant B saw %d stories from Tenant A, want 0", storiesResp.Total)
	}
	if rec := doReq("tok-b", http.MethodGet, "/api/v1/stories/story-tenant-a", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("Tenant B GET Tenant A story = %d, want 404", rec.Code)
	}

	recListGoalsB := doReq("tok-b", http.MethodGet, "/api/ao/goals", "")
	if recListGoalsB.Code != http.StatusOK {
		t.Fatalf("Tenant B list goals = %d", recListGoalsB.Code)
	}
	var goalsResp struct {
		Total int `json:"total"`
	}
	_ = json.Unmarshal(recListGoalsB.Body.Bytes(), &goalsResp)
	if goalsResp.Total != 0 {
		t.Fatalf("Tenant B saw %d goals from Tenant A, want 0", goalsResp.Total)
	}
	if rec := doReq("tok-b", http.MethodGet, "/api/ao/goals/goal-tenant-a", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("Tenant B GET Tenant A goal = %d, want 404", rec.Code)
	}

	recListSessB := doReq("tok-b", http.MethodGet, "/api/v1/sessions?all=true", "")
	if recListSessB.Code != http.StatusOK {
		t.Fatalf("Tenant B list sessions = %d", recListSessB.Code)
	}
	var sessResp struct {
		Total int `json:"total"`
	}
	_ = json.Unmarshal(recListSessB.Body.Bytes(), &sessResp)
	if sessResp.Total != 0 {
		t.Fatalf("Tenant B approver saw %d sessions from Tenant A, want 0", sessResp.Total)
	}
	if rec := doReq("tok-b", http.MethodGet, "/api/v1/sessions/sess-tenant-a", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("Tenant B GET Tenant A session = %d, want 404", rec.Code)
	}

	// 3. Tenant B creates its own idle session, advance clock, and verify IdleSessionReaper sweeps BOTH tenants via Store.System.
	recSessB := doReq("tok-b", http.MethodPost, "/api/v1/sessions", `{"session_id":"sess-tenant-b","profile":"standard","workspace_uri":"scratch://bob","idle_timeout_seconds":60}`)
	if recSessB.Code != http.StatusCreated {
		t.Fatalf("Tenant B create session = %d; body=%s", recSessB.Code, recSessB.Body.String())
	}
	clk.Advance(120 * time.Second)
	reaper, err := NewIdleSessionReaper(IdleSessionReaperConfig{Manager: sessMgr})
	if err != nil {
		t.Fatalf("NewIdleSessionReaper: %v", err)
	}
	sweep := reaper.SweepOnce(ctx)
	if sweep.ListError != nil || len(sweep.Errors) != 0 || len(sweep.Hibernated) != 2 {
		t.Fatalf("multi-tenant reaper sweep = %+v, want 2 hibernated across tenant-a and tenant-b", sweep)
	}
}

func TestMultiTenantForgeSync_PerTenantWebhookSecretAndFailClosed(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a", "tenant-b")

	// Multi-tenant ForgeSyncService without TenantID or TenantBindings fails closed.
	if _, err := NewForgeSyncService(ForgeSyncConfig{
		Store:       st,
		MultiTenant: true,
	}); err == nil {
		t.Fatal("expected NewForgeSyncService to fail closed in multi-tenant mode without tenant bindings")
	}

	svc, err := NewForgeSyncService(ForgeSyncConfig{
		Store:       st,
		MultiTenant: true,
		TenantBindings: []TenantForgeBinding{
			{
				TenantID:      "tenant-a",
				ForgeKind:     domain.ForgeKindGitHub,
				WebhookSecret: "secret-tenant-a",
				Repositories:  []string{"acme-a/app"},
			},
			{
				TenantID:      "tenant-b",
				ForgeKind:     domain.ForgeKindGitHub,
				WebhookSecret: "secret-tenant-b",
				Repositories:  []string{"acme-b/app"},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewForgeSyncService with TenantBindings: %v", err)
	}

	mux := http.NewServeMux()
	RegisterForgeSyncRoutes(mux, nil, svc)

	payloadA := []byte(`{
		"action": "closed",
		"repository": {"full_name": "acme-a/app"},
		"pull_request": {
			"number": 7,
			"title": "Tenant A delivery",
			"merged": true,
			"merged_at": "2026-06-01T11:00:00Z",
			"updated_at": "2026-06-01T11:00:00Z",
			"head": {"ref": "sortie/chg-a--s1"}
		}
	}`)

	// Signed with Tenant B's secret for Tenant A's repo -> rejected 401 (repository_not_bound)!
	badRepoReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/github", bytes.NewReader(payloadA))
	badRepoReq.Header.Set("X-Hub-Signature-256", SignGitHubWebhook("secret-tenant-b", payloadA))
	badRepoReq.Header.Set("X-GitHub-Event", "pull_request")
	badRepoReq.Header.Set("X-GitHub-Delivery", "deliv-cross")
	badRepoRec := httptest.NewRecorder()
	mux.ServeHTTP(badRepoRec, badRepoReq)
	if badRepoRec.Code != http.StatusUnauthorized {
		t.Fatalf("cross-tenant repo webhook = %d, want 401; body=%s", badRepoRec.Code, badRepoRec.Body.String())
	}

	// Signed with Tenant A's secret -> accepted and written strictly to tenant-a!
	okReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/github", bytes.NewReader(payloadA))
	okReq.Header.Set("X-Hub-Signature-256", SignGitHubWebhook("secret-tenant-a", payloadA))
	okReq.Header.Set("X-GitHub-Event", "pull_request")
	okReq.Header.Set("X-GitHub-Delivery", "deliv-a-1")
	okRec := httptest.NewRecorder()
	mux.ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusAccepted {
		t.Fatalf("tenant-a webhook = %d, want 202; body=%s", okRec.Code, okRec.Body.String())
	}

	var keysA, keysB map[string]struct{}
	if err := st.Read(ctx, "tenant-a", func(repos store.Repos) error {
		var getErr error
		keysA, getErr = repos.Execution.DeliveredPlanKeys(ctx, "")
		return getErr
	}); err != nil {
		t.Fatalf("read tenant-a deliveries: %v", err)
	}
	if err := st.Read(ctx, "tenant-b", func(repos store.Repos) error {
		var getErr error
		keysB, getErr = repos.Execution.DeliveredPlanKeys(ctx, "")
		return getErr
	}); err != nil {
		t.Fatalf("read tenant-b deliveries: %v", err)
	}
	if _, ok := keysA["chg-a/s1"]; !ok {
		t.Fatalf("expected chg-a/s1 in tenant-a deliveries, got %v", keysA)
	}
	if len(keysB) != 0 {
		t.Fatalf("expected 0 deliveries in tenant-b, got %v", keysB)
	}
}
