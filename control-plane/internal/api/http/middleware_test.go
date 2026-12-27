package apihttp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

type spyObservability struct {
	mu     sync.Mutex
	audits []ports.AuditEvent
	spans  []ports.TraceSpan
}

func (s *spyObservability) EmitSpan(_ context.Context, span ports.TraceSpan) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.spans = append(s.spans, span)
	return nil
}

func (s *spyObservability) RecordAudit(_ context.Context, ev ports.AuditEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.audits = append(s.audits, ev)
}

func (s *spyObservability) Close() error { return nil }

func TestMiddlewareChainAndProtectPipeline(t *testing.T) {
	obs := &spyObservability{}
	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "tok-op",
				Subject:  "op-1",
				Username: "alice",
				TenantID: "acme",
				Roles:    []domain.Role{domain.RoleOperator},
			},
			{
				Token:    "tok-approver",
				Subject:  "app-1",
				Username: "bob",
				TenantID: "acme",
				Roles:    []domain.Role{domain.RoleApprover},
			},
		},
		IdentityProviders: []ports.IdentityProvider{
			ports.IdentityProviderFunc{
				ProviderName: "pomerium-custom",
				Fn: func(_ context.Context, r *http.Request) ports.IdentityResult {
					if hdr := r.Header.Get("X-Custom-IdP-User"); hdr != "" {
						if hdr == "revoked" {
							return ports.IdentityResult{
								ErrStatus:  http.StatusUnauthorized,
								ErrCode:    "revoked_identity",
								ErrMessage: "identity revoked by IdP",
							}
						}
						return ports.IdentityResult{
							Matched: true,
							Principal: authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
								Subject:    hdr,
								Username:   hdr,
								Issuer:     "pomerium",
								TenantID:   "beta",
								AuthMethod: domain.AuthMethodAuthentikProxy,
								Roles:      []domain.Role{domain.RoleApprover},
								AMR:        []string{"hwk", "mfa"},
							}),
						}
					}
					return ports.IdentityResult{}
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	var gotTenant domain.TenantID
	handler := auth.Protect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tid, err := tenantIDFromContext(r.Context())
		if err != nil {
			t.Errorf("tenantIDFromContext: %v", err)
		}
		gotTenant = tid
		w.WriteHeader(http.StatusCreated)
	}), RouteSecurityOptions{
		Role:          domain.RoleApprover,
		RequireMFA:    true,
		RequireCSRF:   true,
		Action:        "flow.approve",
		Observability: obs,
	})

	// 1. Unauthenticated -> 401
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/flows/f1/approve", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", rec.Code)
	}

	// 2. Operator role -> 403 role_required
	reqOp := httptest.NewRequest(http.MethodPost, "/api/v1/flows/f1/approve", nil)
	reqOp.Header.Set("Authorization", "Bearer tok-op")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, reqOp)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("operator status = %d, want 403", rec.Code)
	}

	// 3. Approver without MFA -> 403 mfa_required
	reqNoMFA := httptest.NewRequest(http.MethodPost, "/api/v1/flows/f1/approve", nil)
	reqNoMFA.Header.Set("Authorization", "Bearer tok-approver")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, reqNoMFA)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("approver without MFA status = %d, want 403", rec.Code)
	}

	// 4. Custom IdentityProvider explicit rejection fails closed -> 401
	reqRevoked := httptest.NewRequest(http.MethodPost, "/api/v1/flows/f1/approve", nil)
	reqRevoked.Header.Set("X-Custom-IdP-User", "revoked")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, reqRevoked)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("revoked custom IdP status = %d, want 401", rec.Code)
	}

	// 5. Custom IdentityProvider with Approver + MFA + TenantID -> 201 + audit + trace span
	reqOK := httptest.NewRequest(http.MethodPost, "/api/v1/flows/f1/approve", nil)
	reqOK.Header.Set("X-Custom-IdP-User", "carol")
	reqOK.Header.Set("X-Request-Id", "req-42")
	reqOK.Header.Set("Origin", "http://example.com")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, reqOK)
	if rec.Code != http.StatusCreated {
		t.Fatalf("custom IdP approver+MFA status = %d, want 201: %s", rec.Code, rec.Body.String())
	}
	if gotTenant != "beta" {
		t.Fatalf("tenant from context = %q, want beta", gotTenant)
	}
	if len(obs.audits) != 1 || obs.audits[0].TenantID != "beta" || obs.audits[0].Action != "flow.approve" || obs.audits[0].StatusCode != http.StatusCreated {
		t.Fatalf("unexpected audits: %+v", obs.audits)
	}
	if len(obs.spans) != 1 || obs.spans[0].Name != "http.flow.approve" || obs.spans[0].TenantID != "beta" {
		t.Fatalf("unexpected spans: %+v", obs.spans)
	}
}
