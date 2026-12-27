package apihttp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

func assertPanicsContaining(t *testing.T, wantSubstr string, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("expected panic containing %q, got no panic", wantSubstr)
		}
		msg, ok := r.(string)
		if !ok {
			t.Fatalf("expected string panic containing %q, got %T (%v)", wantSubstr, r, r)
		}
		if !strings.Contains(msg, wantSubstr) {
			t.Fatalf("panic message = %q, want substring %q", msg, wantSubstr)
		}
	}()
	fn()
}

func newTypedRouterTestAuth(t *testing.T) *Authenticator {
	t.Helper()
	hash, err := HashScryptPassword("s3cr3t-pass")
	if err != nil {
		t.Fatalf("HashScryptPassword: %v", err)
	}
	auth, err := NewAuthenticator(AuthConfig{
		SessionSecret:     "typed-router-test-session-secret-0123456789",
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"10.0.0.0/8", "127.0.0.0/8"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			OperatorGroups: []string{"operators"},
			PlannerGroups:  []string{"planners"},
			ApproverGroups: []string{"approvers"},
		},
		Local: LocalAuthConfig{
			Enabled:      true,
			Username:     "admin",
			PasswordHash: hash,
			Roles:        []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			TenantID:     testTenantID,
		},
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "op-token",
				Subject:  "op-user",
				Username: "op-user",
				Roles:    []domain.Role{domain.RoleOperator},
				TenantID: testTenantID,
			},
			{
				Token:    "planner-token",
				Subject:  "planner-user",
				Username: "planner-user",
				Roles:    []domain.Role{domain.RolePlanner},
				TenantID: testTenantID,
			},
			{
				Token:    "approver-token",
				Subject:  "approver-user",
				Username: "approver-user",
				Roles:    []domain.Role{domain.RoleApprover},
				TenantID: testTenantID,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	return auth
}

type captureObsProvider struct {
	audits []ports.AuditEvent
	spans  []ports.TraceSpan
}

func (c *captureObsProvider) RecordAudit(_ context.Context, ev ports.AuditEvent) {
	c.audits = append(c.audits, ev)
}

func (c *captureObsProvider) EmitSpan(_ context.Context, span ports.TraceSpan) error {
	c.spans = append(c.spans, span)
	return nil
}

func (c *captureObsProvider) Close() error { return nil }

func TestTypedRouter_RegistrationPanicsFailClosed(t *testing.T) {
	auth := newTypedRouterTestAuth(t)
	mux := http.NewServeMux()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	assertPanicsContaining(t, "non-nil ServeMux", func() {
		var tr *TypedRouter
		tr.HandleTenant("GET /api/v1/test", RouteSecurity{Role: domain.RoleOperator}, noop)
	})
	assertPanicsContaining(t, "non-nil ServeMux", func() {
		NewTypedRouter(nil, auth).HandleTenant("GET /api/v1/test", RouteSecurity{Role: domain.RoleOperator}, noop)
	})
	assertPanicsContaining(t, "non-nil Authenticator", func() {
		NewTypedRouter(mux, nil).HandleTenant("GET /api/v1/test", RouteSecurity{Role: domain.RoleOperator}, noop)
	})
	assertPanicsContaining(t, "non-nil handler", func() {
		NewTypedRouter(mux, auth).HandleTenant("GET /api/v1/test", RouteSecurity{Role: domain.RoleOperator}, nil)
	})
	assertPanicsContaining(t, "non-nil handler func", func() {
		NewTypedRouter(mux, auth).HandleTenantFunc("GET /api/v1/test", RouteSecurity{Role: domain.RoleOperator}, nil)
	})
	assertPanicsContaining(t, "HTTP method", func() {
		NewTypedRouter(mux, auth).HandleTenant("/api/v1/methodless", RouteSecurity{Role: domain.RoleOperator}, noop)
	})
	assertPanicsContaining(t, "HTTP method", func() {
		NewTypedRouter(mux, auth).HandleTenant("BREW /api/v1/coffee", RouteSecurity{Role: domain.RoleOperator}, noop)
	})
	assertPanicsContaining(t, "invalid role", func() {
		NewTypedRouter(mux, auth).HandleTenant("GET /api/v1/bad-role", RouteSecurity{
			Role: domain.Role("admin"),
		}, noop)
	})
	assertPanicsContaining(t, "invalid role", func() {
		NewTypedRouter(mux, auth).HandleTenant("GET /api/v1/typo-role", RouteSecurity{
			Role: domain.Role("operater"),
		}, noop)
	})
	assertPanicsContaining(t, "CSRFExemptReason", func() {
		NewTypedRouter(mux, auth).HandleTenant("POST /api/v1/mutate", RouteSecurity{
			Role:       domain.RoleOperator,
			CSRFExempt: true,
		}, noop)
	})
	assertPanicsContaining(t, "CSRFExemptReason", func() {
		NewTypedRouter(mux, auth).HandleTenant("POST /api/v1/mutate", RouteSecurity{
			Role:             domain.RoleOperator,
			CSRFExempt:       true,
			CSRFExemptReason: "   ",
		}, noop)
	})
	assertPanicsContaining(t, "both CSRFExempt and RequireOrigin", func() {
		NewTypedRouter(mux, auth).HandleTenant("POST /api/v1/mutate", RouteSecurity{
			Role:             domain.RoleOperator,
			CSRFExempt:       true,
			CSRFExemptReason: "non-cookie",
			RequireOrigin:    true,
		}, noop)
	})
	assertPanicsContaining(t, "requires RoleApprover", func() {
		NewTypedRouter(mux, auth).HandleTenant("POST /api/v1/mutate", RouteSecurity{
			Role:       domain.RoleOperator,
			RequireMFA: true,
		}, noop)
	})

	// HandlePublic panics.
	assertPanicsContaining(t, "non-nil ServeMux", func() {
		var tr *TypedRouter
		tr.HandlePublic("GET /api/pub", "public", noop)
	})
	assertPanicsContaining(t, "non-empty justification", func() {
		NewTypedRouter(mux, nil).HandlePublic("GET /api/pub", "   ", noop)
	})
	assertPanicsContaining(t, "non-nil handler", func() {
		NewTypedRouter(mux, nil).HandlePublic("GET /api/pub", "public", nil)
	})
	assertPanicsContaining(t, "non-nil handler func", func() {
		NewTypedRouter(mux, nil).HandlePublicFunc("GET /api/pub", "public", nil)
	})
	assertPanicsContaining(t, "HTTP method", func() {
		NewTypedRouter(mux, nil).HandlePublic("/api/pub", "public", noop)
	})
}

func TestTypedRouter_EnforcesAuthRBACMFACSRFAndTenantContext(t *testing.T) {
	auth := newTypedRouterTestAuth(t)
	mux := http.NewServeMux()
	obs := &captureObsProvider{}

	tr := NewTypedRouter(mux, auth)
	okHandler := func(w http.ResponseWriter, r *http.Request) {
		tid, _ := tenantIDFromContext(r.Context())
		w.Header().Set("X-Resolved-Tenant", string(tid))
		w.WriteHeader(http.StatusOK)
	}

	tr.HandlePublicFunc("GET /api/v1/public-ping", "unit test public ping", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	tr.HandleTenantFunc("GET /api/v1/tenant-read", RouteSecurity{
		Role:          domain.RoleOperator,
		AuditAction:   "test.read",
		DeployEnv:     "ci",
		Observability: obs,
	}, okHandler)
	tr.HandleTenantFunc("GET /api/v1/bootstrap-me", RouteSecurity{
		SkipTenantContext: true,
	}, okHandler)
	tr.HandleTenantFunc("POST /api/v1/mutate-post", RouteSecurity{Role: domain.RolePlanner}, okHandler)
	tr.HandleTenantFunc("PUT /api/v1/mutate-put", RouteSecurity{Role: domain.RolePlanner}, okHandler)
	tr.HandleTenantFunc("PATCH /api/v1/mutate-patch", RouteSecurity{Role: domain.RolePlanner}, okHandler)
	tr.HandleTenantFunc("DELETE /api/v1/mutate-delete", RouteSecurity{Role: domain.RoleApprover, RequireMFA: true}, okHandler)
	tr.HandleTenantFunc("POST /api/v1/csrf-exempt", RouteSecurity{
		Role:             domain.RoleOperator,
		CSRFExempt:       true,
		CSRFExemptReason: "non-cookie test endpoint",
	}, okHandler)
	tr.HandleTenantFunc("GET /api/v1/ws-origin", RouteSecurity{
		Role:          domain.RoleOperator,
		RequireOrigin: true,
	}, okHandler)

	// 1. Public route works without auth.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://ao.example.test/api/v1/public-ping", http.NoBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/public-ping = %d, want 200", rec.Code)
	}

	// 2. Unauthenticated request to tenant route -> 401.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://ao.example.test/api/v1/tenant-read", http.NoBody))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /api/v1/tenant-read = %d, want 401", rec.Code)
	}

	// 3. Authenticated operator GET succeeds, injects tenant context, and emits audit/span.
	req := httptest.NewRequest(http.MethodGet, "http://ao.example.test/api/v1/tenant-read", http.NoBody)
	req.Header.Set("Authorization", "Bearer op-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("operator GET /api/v1/tenant-read = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Resolved-Tenant"); got != string(testTenantID) {
		t.Fatalf("X-Resolved-Tenant = %q, want %q", got, testTenantID)
	}
	if len(obs.audits) != 1 || obs.audits[0].Action != "test.read" || len(obs.spans) != 1 {
		t.Fatalf("expected 1 audit + 1 span, got audits=%d spans=%d", len(obs.audits), len(obs.spans))
	}

	// 4. Tenant context enforcement: verified principal with empty TenantID is rejected
	// on default HandleTenant (403 tenant_required) and allowed on SkipTenantContext: true.
	noTenantPrincipal := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer:     LocalIssuer,
		Subject:    "bootstrap-user",
		Username:   "bootstrap-user",
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodLocalScrypt,
	})
	reqNoTenant := httptest.NewRequest(http.MethodGet, "http://ao.example.test/api/v1/tenant-read", http.NoBody)
	reqNoTenant = reqNoTenant.WithContext(authtest.ContextWithPrincipal(reqNoTenant.Context(), noTenantPrincipal))
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, reqNoTenant)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("empty-tenant GET /api/v1/tenant-read = %d, want 403", rec.Code)
	}

	reqBootstrap := httptest.NewRequest(http.MethodGet, "http://ao.example.test/api/v1/bootstrap-me", http.NoBody)
	reqBootstrap = reqBootstrap.WithContext(authtest.ContextWithPrincipal(reqBootstrap.Context(), noTenantPrincipal))
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, reqBootstrap)
	if rec.Code != http.StatusOK {
		t.Fatalf("empty-tenant GET /api/v1/bootstrap-me (SkipTenantContext=true) = %d, want 200", rec.Code)
	}

	// 5. RBAC enforcement: operator cannot call planner POST.
	reqOpPost := httptest.NewRequest(http.MethodPost, "http://ao.example.test/api/v1/mutate-post", http.NoBody)
	reqOpPost.Header.Set("Authorization", "Bearer op-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, reqOpPost)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("operator POST planner route = %d, want 403", rec.Code)
	}

	// 6. Automatic CSRF on ALL mutating methods (POST/PUT/PATCH/DELETE) for cookie/proxy auth.
	for _, tc := range []struct {
		method string
		path   string
		groups string
		amr    string
	}{
		{http.MethodPost, "/api/v1/mutate-post", "planners", ""},
		{http.MethodPut, "/api/v1/mutate-put", "planners", ""},
		{http.MethodPatch, "/api/v1/mutate-patch", "planners", ""},
		{http.MethodDelete, "/api/v1/mutate-delete", "approvers", "hwk,mfa"},
	} {
		badOrigin := httptest.NewRequest(tc.method, "http://ao.example.test"+tc.path, http.NoBody)
		badOrigin.RemoteAddr = "10.0.0.10:1234"
		badOrigin.Header.Set("X-authentik-username", "alice")
		badOrigin.Header.Set("X-authentik-groups", tc.groups)
		badOrigin.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
		if tc.amr != "" {
			badOrigin.Header.Set("X-authentik-amr", tc.amr)
		}
		badOrigin.Header.Set("Origin", "https://evil.example")
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, badOrigin)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("cross-origin %s %s = %d, want 403", tc.method, tc.path, rec.Code)
		}

		sameOrigin := badOrigin.Clone(badOrigin.Context())
		sameOrigin.Header.Set("Origin", "http://ao.example.test")
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, sameOrigin)
		if rec.Code != http.StatusOK {
			t.Fatalf("same-origin %s %s = %d, want 200; body=%s", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	// 7. MFA enforcement on DELETE approver route.
	noMFA := httptest.NewRequest(http.MethodDelete, "http://ao.example.test/api/v1/mutate-delete", http.NoBody)
	noMFA.RemoteAddr = "10.0.0.10:1234"
	noMFA.Header.Set("X-authentik-username", "alice")
	noMFA.Header.Set("X-authentik-groups", "approvers")
	noMFA.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	noMFA.Header.Set("Origin", "http://ao.example.test")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, noMFA)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "mfa_required") {
		t.Fatalf("DELETE without MFA = %d %q, want 403 mfa_required", rec.Code, rec.Body.String())
	}

	// 8. CSRFExempt skips mux-level CSRF when explicitly justified.
	exemptReq := httptest.NewRequest(http.MethodPost, "http://ao.example.test/api/v1/csrf-exempt", http.NoBody)
	exemptReq.RemoteAddr = "10.0.0.10:1234"
	exemptReq.Header.Set("X-authentik-username", "alice")
	exemptReq.Header.Set("X-authentik-groups", "operators")
	exemptReq.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	exemptReq.Header.Set("Origin", "https://evil.example")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, exemptReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("CSRFExempt POST = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// 9. RequireOrigin on GET enforces WebSocket cross-origin rejection.
	badWS := httptest.NewRequest(http.MethodGet, "http://ao.example.test/api/v1/ws-origin", http.NoBody)
	badWS.RemoteAddr = "10.0.0.10:1234"
	badWS.Header.Set("Connection", "Upgrade")
	badWS.Header.Set("Upgrade", "websocket")
	badWS.Header.Set("X-authentik-username", "alice")
	badWS.Header.Set("X-authentik-groups", "operators")
	badWS.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	badWS.Header.Set("Origin", "https://evil.example")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, badWS)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-origin GET WS with RequireOrigin = %d, want 403", rec.Code)
	}
}
