package ports

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func TestIdentityChainFailClosedAndOrdering(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/api/me", nil)
	ctx := context.Background()

	t.Run("falls through unmatched providers to matching provider", func(t *testing.T) {
		chain := NewIdentityChain(
			nil,
			IdentityProviderFunc{
				ProviderName: "first",
				Fn:           func(context.Context, *http.Request) IdentityResult { return IdentityResult{} },
			},
			IdentityProviderFunc{
				ProviderName: "second",
				Fn: func(context.Context, *http.Request) IdentityResult {
					return IdentityResult{
						Matched:   true,
						Principal: authtest.NewOperator("tenant-a", "alice"),
					}
				},
			},
		)
		if len(chain.Providers()) != 2 {
			t.Fatalf("Providers() = %d, want 2", len(chain.Providers()))
		}
		res := chain.Authenticate(ctx, req)
		if !res.Matched || res.Principal.Subject != "alice" {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("stops fail-closed on explicit error without falling through", func(t *testing.T) {
		secondCalled := false
		chain := NewIdentityChain(
			IdentityProviderFunc{
				ProviderName: "bearer",
				Fn: func(context.Context, *http.Request) IdentityResult {
					return IdentityResult{
						ErrStatus:  http.StatusUnauthorized,
						ErrCode:    "invalid_token",
						ErrMessage: "expired bearer token",
					}
				},
			},
			IdentityProviderFunc{
				ProviderName: "cookie-fallback",
				Fn: func(context.Context, *http.Request) IdentityResult {
					secondCalled = true
					return IdentityResult{
						Matched:   true,
						Principal: authtest.NewApprover("tenant-a", "bob"),
					}
				},
			},
		)
		res := chain.Authenticate(ctx, req)
		if secondCalled {
			t.Fatal("second provider should not be called after explicit rejection")
		}
		if !res.Matched || res.ErrStatus != http.StatusUnauthorized || res.ErrCode != "invalid_token" {
			t.Fatalf("unexpected error result: %+v", res)
		}
	})
}

func TestForgePRAndErrors(t *testing.T) {
	pr := ForgePR{MergedAt: "2026-06-15T12:00:00Z", ClosedAt: "2026-06-15T12:00:01Z"}
	if !pr.IsMerged() {
		t.Fatal("expected IsMerged=true when MergedAt is set")
	}
	if got := pr.EffectiveTimestamp(); got != "2026-06-15T12:00:00Z" {
		t.Fatalf("EffectiveTimestamp = %q", got)
	}

	cause := errors.New("boom")
	fe := &ForgeError{Forge: domain.ForgeKindGitHub, StatusCode: 502, Message: "bad gateway", Cause: cause}
	if !errors.Is(fe, cause) {
		t.Fatal("ForgeError.Unwrap did not preserve cause")
	}
	we := &WebhookAuthError{Code: "bad_sig", Message: "signature mismatch"}
	if we.Error() != "bad_sig: signature mismatch" {
		t.Fatalf("WebhookAuthError.Error() = %q", we.Error())
	}
}

func TestOTLPObservabilityProviderEmitSpan(t *testing.T) {
	var received map[string]any
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		gotAuth = r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			t.Errorf("decode otlp payload: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	obs := NewOTLPObservabilityProvider(OTLPConfig{
		Endpoint:    srv.URL,
		Headers:     map[string]string{"Authorization": "Basic test"},
		ServiceName: "ao-control-test",
	})
	defer func() { _ = obs.Close() }()

	err := obs.EmitSpan(context.Background(), TraceSpan{
		Name:      "http.story.decision",
		TenantID:  "acme",
		SessionID: "sess-1",
		Principal: "alice",
		StartTime: time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC),
		EndTime:   time.Date(2026, 6, 15, 12, 0, 1, 0, time.UTC),
		Attributes: map[string]any{
			"http.status_code": 200,
			"audit.verified":   true,
		},
	})
	if err != nil {
		t.Fatalf("EmitSpan: %v", err)
	}
	if gotAuth != "Basic test" {
		t.Fatalf("Authorization header = %q, want Basic test", gotAuth)
	}
	if received == nil || received["resourceSpans"] == nil {
		t.Fatalf("expected resourceSpans in OTLP payload, got %+v", received)
	}
	obs.RecordAudit(context.Background(), AuditEvent{
		Action:     "story.approve",
		TenantID:   "acme",
		Principal:  "alice",
		StatusCode: http.StatusOK,
	})
}
